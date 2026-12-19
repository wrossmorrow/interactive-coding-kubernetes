# Architecture

This is the canonical architecture reference for interactive-coding-kubernetes.
It is cross-checked against the code. Operational guides (Helm values,
OAuth ingress, egress modes) live in
[OPERATIONS.md](OPERATIONS.md) and the site tutorials at
https://ick.wrossmorrow.org; this document covers components, invariants,
and data flow.

```
                          ┌──────────────────────── session-system ────────────────────────────────┐
                          │                                                                        │
operator / browser ──────▶│  session-hub (cmd/session-hub)                                         │
  (just ui, zero          │    - /api/*             browser control plane + embedded SPA (ui/)     │
   ingress tunnel)        │    - /api/hub/events    SSE stream of session_updated events           │
                          │    - /mcp               read-only Streamable-HTTP MCP                  │
                          │    - /internal/archive  ARC v2 github-agent-runner sink (fail-open)    │
                          │    - /internal/analyst/*  read-only Analyst-mode API (own bearer)      │
                          │    - /internal/sessions/{id}/*  sandbox object ingest / compose        │
                          │    - /s/{id}/*          live SSE/RPC reverse proxy to the sandbox      │
                          │                                                                        │
                          │  Sole holder of: GCS Workload Identity (archive bucket) and K8s RBAC.  │
                          └───────────────────────────────────┬────────────────────────────────────┘
                                                              │ per-session spawn (PodSpawner)
                                                              ▼
                          ┌──────────────────────── interactive-sessions ──────────────────────────┐
                          │  sandbox Pod (one per session) — up to 3 containers,                   │
                          │  AutomountServiceAccountToken=false, NetworkPolicy/sandbox-isolation   │
                          │                                                                         │
                          │   envoy          native sidecar (allowlist / EGR-14a credential proxy) │
                          │   github-auth    native sidecar (authoring GitHub App; omitted for    │
                          │                  read-only analyst sessions)                          │
                          │   agent          pi-sessiond running pi --mode rpc                    │
                          │                  (zero GCS/GCP IAM; uploads via the hub only)         │
                          └───────────────────────────────────────────────────────────────────────┘
```

## Components

### `cmd/session-hub` — control plane

The hub is the only component with cloud credentials: GCS Workload Identity
for the session-archive bucket, and cluster RBAC (Role/RoleBinding
`<fullname>-sandbox-manager` on pods/secrets/configmaps/networkpolicies in
the sandbox namespace). The route table lives in `pkg/hub/server.go`:

| Route | Handler area | Purpose |
| --- | --- | --- |
| `/api/*` (e.g. `/api/sessions`, `/api/board`, `/api/models`) | public, auth-gated (`auth.mode: proxy-headers`) | browser control plane + embedded zero-build SPA (`ui/`) |
| `GET /api/hub/events` | `pkg/hub/events` `EventLog` | SSE stream of `session_updated` events (`Last-Event-ID` reconnect cursor) |
| `GET /api/k8s-events` | `pkg/hub/k8sevents.go` | read-only bounded Kubernetes informer view (issue #426); see below |
| `POST /mcp` | `pkg/hub/mcp.go` | stateless read-only Streamable-HTTP MCP, repo-scoped bearer tokens |
| `POST /internal/archive` | ARC v2 sink | `github-agent-runner` multipart ingest (`metadata` + gzipped `transcript` + optional `wip.patch.gz`), `SESSION_SINK_TOKEN` bearer, fail-open |
| `/internal/analyst/*` | analyst API | read-only list/transcript/metrics/search with a separate `an_` bearer |
| `/internal/sessions/{id}/*` | `pkg/hub/ingest.go` | sandbox object ingest (`PUT/GET` objects, list, compose, events) — the hub is the sole archive writer |
| `GET/POST /s/{id}/{rest...}` | `handleSessionProxy` | live SSE/RPC reverse proxy to the per-session daemon |

With `service.internalPort` set, the public listener drops `/internal/*` and
`/mcp` (404) and the internal listener serves them — see the commented
`service.internalPort` knob in `charts/k8s-agents/values.yaml`.

### `cmd/pi-sessiond` — per-sandbox daemon

One headless daemon per session (`pkg/sessiond`). It supervises the coding
agent as `pi --mode rpc` (`pkg/pirpc`), streams JSONL transcript parts to the
hub (`/internal/sessions/{id}/objects/*`), uploads the packaged
`workspace.bundle` (unpushed git commits + staged/unstaged working tree, via
`workspace.SaveBundle` in `pkg/workspace`), a metric resource-sample history
(`sessions/<id>/metrics.jsonl.gz`), and exposes the local control surface
(flush/pause/close/RPC proxy) that the hub proxies through `/s/{id}/*`. On
startup it rehydrates a rejoined or forked session (see
[Pause-to-zero & bundle hydration](#pause-to-zero--bundle-hydration)).

### `cmd/k8s-agents` — zero-ingress dev CLI

`just ui` runs `k8s-agents ui`, which `kubectl port-forward`s
`svc/session-hub` to `127.0.0.1:8787` with auto-reconnect and a health
watchdog — no ingress, no LoadBalancer. Same binary family also backs
future operator tooling; it holds no server state.

## Spawner parity

The hub never talks to child processes or pods directly — it drives sandbox
lifecycle through one interface, `hub.Spawner` (`pkg/hub/spawner.go`):

```go
type Spawner interface {
    Spawn(ctx context.Context, spec SpawnSpec) (endpoint string, err error)
    Endpoint(sessionID string) (string, bool)
    Running(sessionID string) bool
    WaitExit(ctx context.Context, sessionID string)
    Stop(ctx context.Context, sessionID string) error
    CloseAll() error
}
```

Two implementations:

- **`LocalSpawner`** (`pkg/hub/spawner.go`) — spawns child processes running
  `pi-sessiond`/`pi`. Used by `just dev` and the E2E in `pkg/hub/hub_test.go`.
  It scrubs hub/cloud/GitHub credentials from child subprocesses
  (`SESSION_HUB_TOKEN`, `SESSION_SINK_TOKEN`, `AGENT_GATEWAY_TOKEN`,
  `GITHUB_TOKEN`/`GH_TOKEN`, `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_`/`GCP_`/
  `CLOUDSDK_` prefixes, …) so `pi` tool calls never inherit control-plane
  credentials.
- **`k8s.PodSpawner`** (`pkg/k8s/spawner.go`) — creates the up-to-3-container
  sandbox Pod plus the `NetworkPolicy/sandbox-isolation` rule set in the
  `interactive-sessions` namespace, and resolves the daemon endpoint from the
  pod status.

**Invariant (fix-behavior-once):** both spawners implement the same
interface and the hub, not the spawner, owns lifecycle behavior. A behavior
fix belongs in `pkg/hub`, never per-spawner; the local E2E staying green is
the proxy for the Kubernetes path.

```mermaid
sequenceDiagram
    actor U as operator / browser
    participant H as session-hub
    participant S as PodSpawner
    participant D as pi-sessiond (sandbox)
    participant G as archive (GCS / DirStore)

    U->>H: POST /api/sessions (create)
    H->>S: Spawner.Spawn(SpawnSpec)
    S-->>H: daemon endpoint
    H->>D: POST /s/{id}/* (RPC proxy)
    loop session lifetime
        D->>H: PUT /internal/sessions/{id}/objects/* (JSONL parts, metrics)
        H->>G: write objects (hub is sole archive writer)
    end
    H-->>U: SSE session_updated via GET /api/hub/events
    U->>H: POST /api/sessions/{id}/pause
    H->>D: pause (flush + workspace.bundle upload)
    S-->>H: pod deleted (pause-to-zero)
```

## Hub owns the archive

The daemon **never** writes the session store directly. It uploads objects to
`/internal/sessions/{id}/*` and the hub is the sole writer (GCS or DirStore).
When a daemon flush arrives, `mergeHubMetadata` (`pkg/hub/ingest.go`) merges
it against the stored metadata and is authoritative for every hub-owned
field:

- PR linkage (`PRNumber`, `PRAutoLinked`, `PRExplicitlyUnlinked`),
  `IssueNumber` / `IssueNumbers` / `IssueRefs`, wake-policy bookkeeping
  (`WakePolicy`, `MaxWakeupsPerHumanTurn`, `WakeupsSinceHumanTurn`,
  `LastProcessedReviewID`, …), counters, and `ForkedFrom`.
- The in-flight `starting` status survives daemon flushes; only an explicit
  daemon close may leave it.

Daemon-driven transitions to `paused` or `closed` still win — the merge rule
is "hub fields are preserved, lifecycle transitions from the daemon are
respected", not "hub overwrites daemon".

## Pause-to-zero & bundle hydration

Pause-to-zero is what makes a session cost `$0` on GKE Autopilot while losing
nothing:

1. **Pause** — `POST /api/sessions/{id}/pause` drives the daemon's `Pause`
   (`pkg/sessiond/server.go`): flush pending JSONL lines, package the working
   tree with `workspace.SaveBundle` (unpushed commits via `git bundle` +
   staged/unstaged changes as tar), upload the bundle to
   `sessions/<id>/workspace.bundle`, set `status="paused"` (never `_closed`),
   and broadcast `session_paused`.
2. **Zero-out** — the hub/spawner deletes the sandbox pod. Only
   `workspace.bundle` and the JSONL offset survive; no pod, no cost.
3. **Resume/rejoin** — `POST /api/sessions/{id}/rejoin` spawns a fresh pod;
   on startup `cmd/pi-sessiond/main.go` rehydrates via
   `sessions.ReadRawJSONL` (rewriting the session-header CWD to the new
   workdir) and `workspace.RestoreBundle`, then replays the upload offset.
   A rescued WIP patch (`wip.patch.gz`) is applied best-effort on top of the
   restored tree.
4. **Fork** — `POST /api/sessions/{id}/fork` (`pkg/hub/server.go`) copies the
   source transcript, the `workspace.bundle`, and — when present — the WIP
   patch to the new session's object keys, so the forked run rehydrates the
   source's uncommitted work.

## Session lifecycle

Statuses (`pkg/sessions/types.go`): `starting`, `active`, `needs-attention`,
`paused`, `closed`. `needs-attention` is the wake-up watcher's signal that a
linked PR got a new review worth the human's attention.

```mermaid
stateDiagram-v2
    [*] --> starting: POST /api/sessions
    starting --> active: sandbox healthy / first flush
    starting --> paused: startup settle finds nothing to run
    active --> needs_attention: wake-up watcher (review staged)
    needs_attention --> active: human prompt resumes
    active --> paused: POST pause (flush + bundle, pod deleted)
    needs_attention --> paused: POST pause
    paused --> active: rejoin / resume (bundle hydration)
    active --> closed: POST close (compacted.jsonl.gz, _closed)
    paused --> closed: POST close
    closed --> [*]
    note right of paused
        pod deleted → $0 on Autopilot;
        workspace.bundle + JSONL
        offset preserved in archive
    end note
```

## High availability

The hub runs multi-replica behind one Service; shared state lives in
GCS/Postgres, not in-process:

- **Session metadata state layer** (`pkg/hub/state`): `SessionStateStore`
  with a blob-backed `BlobStateStore` and a Postgres `PostgresStateStore`
  (pgx/v5, embedded migrations). The index is hydrated lazily on first use —
  concurrent readers wait for the in-flight hydration instead of erroring,
  and failures honor a cooldown (`pkg/hub/state/state.go`); the hub's
  `listSessionMetas` returns `nil` on hydration failure so callers surface a
  5xx rather than an empty UI.
- **Durable event log** (`pkg/hub/events`): `EventLog` behind
  `GET /api/hub/events` — an in-memory `MemoryEventLog` ring buffer and a
  partitioned `PostgresEventLog` (`hub_events`) that fans out with
  LISTEN/NOTIFY plus a bounded fallback poll, deduplicated against a shared
  LISTEN loop, and replays from a `Last-Event-ID` reconnect cursor.
- **Ingestor/web role split** (issues #521/#525): GitHub-side work (board
  polling, webhook reconciliation, notifications) runs in a single
  `--role=ingestor` replica; `--role=web` replicas are the stateless UI +
  interactive-session + live-proxy tier — they build a stateless Spawner
  (session create/pause/close/fork/rejoin, the `/s/{id}` live proxy and
  the EgressGrant surface all work), read the shared board cache, and
  proxy webhook deliveries to the ingestor (no TaskWatcher, no direct
  webhook ingest, no Slack notifier). Wake-up polling does NOT run in the
  split topology yet: the ingestor builds no Spawner at all, and N web
  replicas would duplicate every wake-up (deferred to a follow-up; the
  hub logs a startup warning). Because
  exactly one process writes each GitHub-derived surface, the
  cross-replica board-sync layer (leader locks, peer catch-up sync,
  incremental refresh) is gone — web replicas simply render the shared
  store and proxy webhook deliveries to the ingestor. Multi-replica
  therefore requires the split: N `--role=all` replicas would duplicate
  GitHub sweeps and Slack notifications (the notifier dedups per
  process), so the chart fails `hub.replicas > 1` unless
  `hub.ingestor.enabled`.
- **Internal dispatch surface** (`pkg/hub/dispatch.go`, issues #532/#632):
  the ingestor builds no Spawner and owns no object store, so
  session/transcript operations route through `DispatchClient`
  (`NewDispatchClient`): with `--web-internal-url` set it runs as a remote
  HTTP client against the web tier's internal listener, presenting the shared
  `--internal-dispatch-token` bearer; with no web URL configured it calls the
  server in-process (role=all parity — the same handler code, no HTTP hop and
  no bearer gate). The dispatch paths are
  `/internal/sessions/{id}/{prompt|rejoin|close|drafts|submit-drafts}` —
  `drafts` lists a planner session's drafted issue chain and
  `submit-drafts` submits it in dependency order (what the Slack
  `!submit` command and draft reactions drive).
- **UnconfiguredStore fail-loudly contract** (`pkg/sessions/store.go`,
  wired in `cmd/session-hub/store.go`): the storeless `--role=ingestor`
  process gets `sessions.NewUnconfiguredStore` instead of a silently empty
  local DirStore — every Store method returns an explicit error explaining
  the role has no object store. A code path that reaches for store I/O on
  the ingestor without routing through `DispatchClient` therefore fails
  loudly at the call site instead of silently reading/writing the wrong
  tier's data.
- **Stateless auth**: `SESSION_TOKEN_SIGNING_KEY` makes per-session tokens
  verifiable across replicas.
- **Crash reconcile sweep** (`Server.ReconcileStartingSessions` +
  `Server.ReconcileActiveSandboxes`, issues #520/#525): sandbox lifecycle
  transitions are replica-local — only the replica that spawned a sandbox
  runs its `Spawner.WaitExit` → `NotifyExit` watcher — so a crashed or rolled
  replica would otherwise leave the shared store claiming `active` for a
  sandbox nobody watches (the read paths downgrade only their own response
  copy). Every role that builds a Spawner therefore runs a grace-windowed
  sweep (`--role=web` re-runs it on a timer) that re-settles stranded
  `starting` rows and persists the `active` → `paused` downgrade for
  interactive sessions with no live sandbox, resolved cluster-wide via
  `Spawner.RunningSet`, publishing `session_updated` and revoking the
  replica's session tokens on the transition.

## Kubernetes event surface

Sandbox provisioning runs in-cluster, so the UI needs to see what the
kubelet is saying. `GET /api/k8s-events` (`pkg/hub/k8sevents.go`, issue
#426) answers from per-replica bounded informers
(`pkg/k8s.K8sEventWatcher` runs them per configured namespace via
`--k8s-event-namespaces`) — the hub is read-only against the apiserver, never
writes events, and answers `enabled=false` (200, not 502) when no informer is
wired (local spawner). The `ui/static/k8sevents.js` modal (issue #427) polls
it for a warning-count chip, the `#k8s-events-modal` panel, and an inline
feed in the provisioning banner.

## Sandbox isolation & egress

- **NetworkPolicy `sandbox-isolation`** (rendered by `pkg/k8s`): ingress only
  from session-hub in `session-system` on the daemon port; egress only to
  DNS (53), the ai-gateway (8080), session-hub (8787), and external HTTPS
  (443), with the GKE metadata endpoint (169.254.169.254/32) and RFC1918
  ranges explicitly excluded.
- **Egress proxy**: the `envoy` native sidecar enforces the allowlist
  (GitHub + package registries) and hosts the EGR-14a loopback credential
  proxy (`127.0.0.1:10001`): gateway bearer, `SESSION_HUB_TOKEN` (session
  ingest), and the analyst bearer are injected upstream from a projected
  `egress-creds` volume and never ride the `agent` container's env.
- **No cloud credentials in sandboxes**: `AutomountServiceAccountToken=false`,
  no GCS IAM; sandboxes reach the archive only through the hub's ingest API
  (through the credential proxy on the envoy backend).

See [SECURITY.md](SECURITY.md) and [OPERATIONS.md](OPERATIONS.md) for the
full egress-matrix (static vs dynamic-grants modes, EGR-01 gating, approvals
via proctor RPC) and the Helm values reference.

## Related invariants

- **Hub owns the archive** — daemon uploads only; `mergeHubMetadata` merges.
- **Spawner parity** — fix behavior in `pkg/hub`, once.
- **No cloud credentials in sandboxes** — no new egress, no GCS IAM.
- **UI stays zero-build** — `ui/static/*` embedded via `ui/embed.go`, tests in
  `ui/app.test.mjs` (`node --test`).