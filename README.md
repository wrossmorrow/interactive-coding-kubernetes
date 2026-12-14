# interactive coding agents in kubernetes

Model-agnostic Kubernetes interactive coding-session workbench for [`pi`](https://pi.dev/) (`pi --mode rpc`).

The repo ships a control-plane server (`session-hub`, `cmd/session-hub`), a per-sandbox headless daemon (`pi-sessiond`, `cmd/pi-sessiond`), a zero-ingress dev CLI (`cmd/k8s-agents`), a decoupled web UI (`ui/`), and a Helm OCI chart (`charts/k8s-agents`) that deploys session-hub onto GKE Autopilot and spawns ephemeral per-session sandbox Pods into an `interactive-sessions` namespace.

## Architecture

```
                        ┌──────────────────────── session-system ─────────────────────────────────┐
                        │                                                                        │
 operator / browser ───▶│  session-hub (cmd/session-hub)                                          │
  (just ui, zero        │    - /api/*        browser control plane + embedded SPA (ui/)            │
   ingress tunnel)      │    - /api/hub/events  SSE stream of session_updated events              │
                        │    - /mcp           read-only Streamable-HTTP MCP (repo-scoped tokens)  │
                        │    - /internal/archive  ARC v2 github-agent-runner sink (fail-open)    │
                        │    - /internal/analyst/*  read-only Analyst-mode API (separate bearer) │
                        │    - /internal/sessions/{id}/*  sandbox object ingest / compose        │
                        │    - /s/{id}/*     live SSE/RPC reverse proxy to the sandbox daemon     │
                        │                                                                        │
                        │  Sole holder of: GCS Workload Identity (session archive bucket) and     │
                        │  K8s RBAC (pods / secrets / configmaps / networkpolicies in the         │
                        │  sandbox namespace). session-hub is the only component with cloud IAM.   │
                        └───────────────────────────┬──────────────────────────────────────────────┘
                                                    │ per-session spawn (K8sPodSpawner)
                                                    ▼
                        ┌──────────────────────── interactive-sessions ───────────────────────────┐
                        │  sandbox Pod (one per session) — up to 3 containers, zero GCS/GCP IAM,          │
                        │  AutomountServiceAccountToken=false, NetworkPolicy/sandbox-isolation    │
                        │                                                                         │
                        │   envoy          native sidecar (allowlist / EGR-14a credential proxy)   │
                        │   github-auth    native sidecar (authoring GitHub App; omitted for      │
                        │                 read-only analyst/planner sessions)                    │
                        │   agent          pi-sessiond running pi (no cloud credentials)          │
                        └─────────────────────────────────────────────────────────────────────────┘
```

**Sandbox isolation (NetworkPolicy `sandbox-isolation`, created by the spawner):** ingress only from session-hub in `session-system` on the daemon port; egress only to DNS (53), the ai-gateway (8080), session-hub (8787), and external HTTPS (443) with the GKE metadata endpoint (169.254.169.254/32) and RFC1918 ranges explicitly excluded.

**Egress proxy:** `envoy` native sidecar (`envoyproxy/envoy:v1.40-latest`, bootstrap ConfigMap `sandbox-envoy-bootstrap`) enforcing an allowlist covering GitHub and package registries alongside the EGR-14a loopback credential proxy — sandboxes hold no cloud credentials, so they cannot reach private GCS even though `storage.googleapis.com` is allowed for public reads.

**Identity & RBAC:** only session-hub holds GCS Workload Identity and cluster RBAC (Role/RoleBinding `<fullname>-sandbox-manager` (e.g. `session-hub-sandbox-manager`) on pods/secrets/configmaps/networkpolicies in the sandbox namespace). The sandbox ServiceAccount is never mounted into the agent container (`AutomountServiceAccountToken=false`).

**ARC v2 CI integration (`github-agent-runner`):**
- `POST /internal/archive` (multipart/form-data: `metadata` JSON part + optional gzipped `transcript` part + optional gzipped `patch` part carrying a rescued WIP diff, `wip.patch.gz`), authenticated with the shared `SESSION_SINK_TOKEN` bearer secret (chart: `sessionSink.secretName` / `sessionSink.secretKey` / `sessionSink.optional`). The patch is best-effort: it is bounded (5 MiB compressed / 32 MiB decompressed) and dropped cleanly when oversized or invalid, without losing the transcript/metadata.
- Accepts incremental `status: "active"` updates for in-progress runs — the transcript and metadata stream live into the archive while the ARC pod is still running; the final update writes `_closed` and the compacted transcript.
- Ephemeral `agentrunner` pods can also read session history via the read-only repo-scoped `POST /mcp` endpoint (see below).

## Core Features

- **Lifecycle & Pause-to-Zero** — `active` / `needs-attention` / `paused` (`$0` on Autopilot: sandbox pod deleted, `workspace.bundle` and the JSONL offset preserved, pod re-created on rejoin/resume) / `closed` (writes `sessions/<id>/_closed` and `compacted.jsonl.gz`). `POST /api/sessions/{id}/fork` creates a new session from a paused or archived one with optional toolchain / size / provider / model overrides — including forking archived ARC CI runs.
- **Sandbox resource presets** (`size` on create/fork, `small`|`medium`|`large`):
  - `small` — 1 CPU / 2Gi memory / 4Gi ephemeral storage
  - `medium` — 2 CPU / 4Gi / 8Gi (default for compiled toolchains: `golang`, `rust`, `java17`, `java21`)
  - `large` — 4 CPU / 8Gi / 8Gi (within GKE Autopilot's 10Gi pod ephemeral-storage cap: 8Gi + 1Gi envoy + 1Gi github-auth)
  - Analyst sessions default to `small`. Other (unspecified) toolchains default to `small`.
- **PR review wake-up loop & auto-linking** — interactive sessions linked to a PR poll via conditional ETag (`If-None-Match`) requests against GitHub's REST API (zero inbound webhooks). `wake_policy`: `evaluate-and-stage` (default; marks the session `needs-attention` and links the archived CI review transcript), `auto-push`, or `off`. `max_wakeups_per_human_turn` (default `1`) is a guardrail against author-vs-reviewer ping-pong loops, reset with each human prompt. The daemon re-reads repo/branch/HEAD SHA on every flush, and the watcher auto-discovers the open PR for the live branch (`FindOpenPR`) — auto-linked PRs are re-validated every tick and unlinked when the branch no longer has one; explicitly user-linked PRs are never touched.
- **Read-Only Analyst Mode** — zero-repo meta-sessions (`kind: analyst`, default toolchain `python`, no `github-auth` sidecar) that query the archive over `/internal/analyst/*` with a separate `an_<sessionID>.<hex>` bearer token. On the `envoy` backend the bearer never rides the sandbox env (EGR-14a, issue #407): `SESSION_ANALYST_URL` points at the in-pod credential proxy's loopback `/analyst` prefix (`http://127.0.0.1:10001/analyst`) and the hop injects the token upstream — plain `curl` with no `Authorization` header. (`LocalSpawner`/`just dev` keeps the legacy `SESSION_ANALYST_TOKEN` env.) Endpoints: `GET /internal/analyst/sessions` (filters: `kind`, `repo`, `pr`, `status`, `model`, `verdict`), `GET /internal/analyst/sessions/{id}/transcript` (`?format=raw` for raw JSONL), `GET /internal/analyst/search?q=...` (bounded substring search across metadata + transcripts).
- **Read-Only MCP server (`POST /mcp`)** — stateless Streamable-HTTP JSON-RPC 2.0 server authenticated with repo-scoped bearer tokens (`MCP_TOKENS_FILE` or inline `SESSION_HUB_MCP_TOKENS`, matching `list`-style JSON: `[{ "id": "...", "token": "...", "repos": ["owner/repo" | "owner/*" | "*/repo" | "*"] }]`). Repo allowlists are enforced per tool call. Tools: `list_sessions`, `get_session_summary`, `get_session_turns`, `get_session_patch`, `search_session_transcript`, `list_egress_grants`. Exported for ephemeral `agentrunner` pods to inspect prior runs without write access. `list_egress_grants` exposes the enforced egress escalation state (`pending`/`approved`/`denied`) so a session can re-evaluate a blocked egress from structured state rather than transcript prose — `session_id` scopes to the session's own escalation (its live `EgressEscalationRef`, falling back to the sticky last-escalation ref after a decision so the approved/denied outcome stays observable), while the unfiltered listing requires a wildcard (`*`) repo scope because EgressGrant objects carry no repo attribution; it is strictly read-only — approvals stay on `POST /api/egress-grants/{ns}/{name}/approve|deny`. Note the auth path: sandboxes reach the hub on the internal listener via `SESSION_HUB_URL`, but `/mcp` requires a bearer MCP token — callers needing `list_egress_grants` must hold one (delivering MCP tokens to sandboxes, e.g. via the credential proxy, is tracked separately).
- **Web UI (`ui/`)** — embedded, zero-build SPA (`GET /` serves `ui/static/`): instant cached sidebar (`/api/sessions` + live `/api/hub/events` SSE) with search and kind/status filters (`live` = active + needs-attention), read-only live streaming of in-progress ARC CI sessions (transcript re-fetched on each live update), `Escape` / Stop / `/abort` (and `/pause`, `/close`, `/compact`, `/model`, `/name`, `/reload`) slash commands, `View CI Review` links to the archived review transcript, and the Fork modal (toolchain / size / provider / model overrides).
- **Reverse-proxy awareness (`publicUrl`)** — set `publicUrl` (e.g. `https://agents.example.com`) when session-hub is served over HTTPS behind an external load balancer and reverse proxy. When set, WebSocket/SSE `Origin` headers are validated against the `publicUrl` origin (scheme + host) and rejected with `403` on mismatch; the `publicUrl` host is added to the `Host`-header allowlist (alongside any `allowedHosts`); absolute URLs are built from `X-Forwarded-Proto` / `X-Forwarded-Host` where they are constructed; and active SSE streams emit `: keepalive` comments every ~25s so the proxy does not drop idle interactive sessions. Default empty `publicUrl` preserves local/dev behavior unchanged.
- **Trusted-proxy identity headers (`auth.mode: proxy-headers`)** — fail-closed trusted-proxy identity contract for deploying behind cloud-agnostic authorized ingress (e.g. Envoy Gateway + `oauth2-proxy` with GitHub/Google OAuth, Envoy OIDC, or IAP). When enabled, every public UI, API, and WebSocket/SSE route requires the configured `userHeader` (default `X-Forwarded-User`, falling back to the `emailHeader` value): missing/empty → `401`. The optional `allowedUsers` allowlist (matching user or email, case-insensitive) → `403` on mismatch. `/internal/*`, `/mcp`, and health endpoints are never gated (they keep their own bearer tokens / no auth). `GET /api/me` returns `{ "user", "email", "logoutUrl" }` (or `{ "authMode": "none" }` when disabled), and the UI header shows the signed-in user with a sign-out link when `logoutUrl` is set. An authenticated identity is attached to the request context, logged (auth-rejection and session-create log lines carry the user/`author`), and recorded in newly created session metadata (`author`). Default `auth.mode: none` preserves local/dev behavior unchanged; an unknown `auth.mode` is rejected at startup (`--auth-mode`) and fails closed in-process (normalized to `proxy-headers`). See "Deploying behind OAuth-ready ingress" below for the full operator guide.

## Session resource metrics

Pan-session resource telemetry is archived alongside the transcript so it can be queried with zero Prometheus/TSDB infrastructure.

**Sample schema** — one flat JSON line per sample in `sessions/<id>/metrics.jsonl.gz` (gzip JSONL). All fields are optional; tags are copied from `metadata.json` at write time:

```json
{"ts":"2026-05-06T12:00:01Z","cpu_usec":1500000,"throttled_usec":250000,"mem_bytes":1000000000,"mem_limit":4000000000,"mem_peak":0,"disk_used":500000000,"disk_limit":8000000000,"pids":12,"threads":34,"top_procs":["go","compile","link"],"session_id":"...","toolchain":"golang","size":"medium"}
```

- `ts` — RFC3339Nano string. `cpu_usec` / `throttled_usec` are cumulative over the whole sample interval.
- `mem_bytes` / `mem_limit` / `mem_peak`, `disk_used` / `disk_limit` in bytes; `pids` / `threads` are counts; `top_procs` is at most 3 process names.
- The buffer is capped at 128 samples; on overflow the oldest samples are thinned evenly (first and newest retained) to stay under the ~4 KB gzipped object target.

**Roll-up** — every flush and close rewrites the object and recomputes `resource_summary` in `sessions/<id>/metadata.json` (`cpu_sec` = Σ `cpu_usec` µs / 1e6, `throttled_sec` = Σ `throttled_usec` / 1e6, peaks = max of `mem_bytes` (falling back to `mem_peak`), `disk_used`, `pids`, `threads`). Because the roll-up is written into the same `metadata.json` that `GET /api/sessions` and `GET /internal/analyst/sessions` serialize, per-session totals are exposed with no extra reads.

**Endpoints:** `GET /api/sessions/{id}/metrics` (control plane, same auth as the rest of the UI) and `GET /internal/analyst/sessions/{id}/metrics` (analyst bearer). Both return `{"sessionId": ..., "samples": [...]}` (404 when no metrics object exists).

**MotherDuck/DuckDB** — since every line is self-contained flat JSON, the archive loads straight into DuckDB next to the transcript's `token_usage` — e.g. a per-session join of samples against `token_usage` to answer "what % of solve wall time is CPU-bound compile vs. LLM wait?":

```sql
-- One flat row per session, joined against token_usage for the LLM side.
with metrics as (
  select session_id, ts, cpu_usec, throttled_usec, mem_bytes, disk_used
  from read_json_auto('sessions/*/metrics.jsonl.gz')
),
rollup as (
  select session_id,
         max(ts::timestamp) - min(ts::timestamp) as wall_span,
         sum(cpu_usec)/1e6          as cpu_sec,
         sum(throttled_usec)/1e6     as throttled_sec,
         max(mem_bytes)              as peak_mem_bytes
  from metrics group by session_id
)
select r.session_id,
       r.wall_span, r.cpu_sec, r.throttled_sec, r.peak_mem_bytes,
       t.prompt_tokens, t.completion_tokens, t.turn_count
from rollup r
left join metadata_token_usage t on t.session_id = r.session_id
order by r.session_id;
```

Comparing `wall_span`, `cpu_sec`, and `throttled_sec` against a `token_usage`
column per turn (LLM wall time) answers "what % of solve wall time is CPU-bound
compile vs. LLM wait?" — or, per toolchain/size, "is `go test -race` hitting
3.8 GiB on medium?" by grouping on `toolchain, size`. See the companion
sampling issue for the `pi-sessiond` sampler that populates
`sessions.Ref.Metrics`.

## Deploying on Kubernetes (Helm OCI)

The chart (`charts/k8s-agents`) installs the session-hub Deployment (`session-system` namespace), a ClusterIP Service (`session-hub:8787`), the `interactive-sessions` Role/RoleBinding, the model-catalog ConfigMap, and (optionally) the GitHub App ConfigMap:

```bash
helm upgrade --install k8s-agents oci://ghcr.io/wrossmorrow/charts/k8s-agents \
  --namespace session-system --create-namespace \
  --set gcs.bucket=<your-session-archive-bucket>
```

Key `values.yaml` sections:

| Section | Purpose |
| --- | --- |
| `gcs.bucket` | GCS bucket for session archives (sessions, parts, workspace bundles). Empty = local DirStore fallback (local dev only). |
| `sessionSink` | `{ secretName, secretKey, optional }` — shared bearer secret for ARC v2 `POST /internal/archive`. Defaults to optional. |
| `mcp` | `{ tokensSecretName, tokensSecretKey, optional }` — mounts a Secret of repo-scoped MCP tokens and sets `MCP_TOKENS_FILE` (file source only; inline `SESSION_HUB_MCP_TOKENS` is also supported on the CLI). |
| `wakeup` | `intervalSeconds` (0 disables; chart default 0 / CLI default 60), `githubAppSecretName` + `githubAppKeyFile` (preferred; reuses `sandbox.githubApp.appId` / `installationId`), or `githubTokenSecretName` + `githubTokenSecretKey` (static `GITHUB_TOKEN`). |
| `sandbox` | `imageRepository` / `imageTag` (thin `k8s-agents-sandbox-<toolchain>` images), `gatewayEndpoint`, `gatewaySecretName`, `idlePauseSeconds`, `activeDeadlineSeconds` (pod-level activeDeadlineSeconds backstop, 0 disables; issue #434), `modelCatalogConfigMap`, `egress.{backend, dynamicGrants.enabled, envoyImage, decisionPointImage, proctorAddress, proctorCAConfigMap, proctorTokenAudience, approvals, grantTTL, kubernetesApiCidrs, gateAddress, gateCAConfigMap, gateAudience, gateDNSServers}`, `githubApp.{enabled, secretName, configMapName, createConfigMap, appId, installationId}`. |
| `modelCatalog` | `gatewayEndpoint`, `defaultProvider`, `defaultModel`, `models[]` (`provider` / `id` / `name` / `reasoning` / `input` / `contextWindow` / `maxTokens`) — rendered as `models.json` into both namespaces. |
| `sandboxNamespace` (+ `createSandboxNamespace`) | Where sandbox Pods spawn (default `interactive-sessions`); also where the RBAC Role/RoleBinding is created. |
| `auth` | `{ mode, userHeader, emailHeader, allowedUsers, logoutUrl }` — trusted-proxy identity contract. `mode: none` (default) keeps local/dev behavior; `mode: proxy-headers` gates all public UI/API/SSE routes on the configured user header (401 if missing, 403 if not in `allowedUsers`). Set `userHeader` / `emailHeader` to the ingress-injected header names (defaults `X-Forwarded-User` / `X-Forwarded-Email`). |
| `publicUrl` | Public base URL the hub is served at behind a reverse proxy (e.g. `https://agents.example.com`). When set, WebSocket/SSE origins are validated against it and its host is added to the Host allowlist. Empty = local/dev. |
| `extraEnv` | List of container `env` entries appended to the `session-hub` container (each entry rendered as a YAML map, e.g. `{ name: FOO, value: bar }` or a `valueFrom` secretKeyRef). |
| `networkPolicy` | `{ enabled, publicIngressNamespaces, internalIngressNamespaces }` — opt-in NetworkPolicy restricting ingress to the `session-hub` pods (see below). |
| `hub` | `replicas` (default 1; multi-replica hub controls live here), `tokenSigningKey.{existingSecret,secretKey}` — injects `SESSION_TOKEN_SIGNING_KEY` from an existing Secret (consumed by the hub for stateless per-session token verification across replicas; pair with `postgres.enabled` when `replicas > 1`), `startupProbe.{enabled,failureThreshold,periodSeconds}` — gates liveness/readiness until cold-start migrations/backfill finish (`/healthz`). |
| `serviceAccount` / `rbac` / `service` / `image` / `resources` / `nodeSelector` / `tolerations` / `affinity` / `allowedHosts` / `podAnnotations` / `replicaCount` (deprecated: use `hub.replicas`) | Release-level controls (Service type/port, `service.internalPort`, rollout, host allowlist, etc.). |

### Optional separate internal listener

`session-hub` normally serves the UI/API and the internal/cluster-only endpoints (`/internal/*`, `/mcp`, `/api/health`) on one port (`8787`, `service.port`). To avoid exposing internal routes on a public listener, set `service.internalPort` (e.g. `8788`): the Deployment then runs a second listener on `0.0.0.0:<internalPort>` (via `INTERNAL_LISTEN_ADDR`), the Service exposes a named `internal` port, and the readiness/liveness/startup probes target `/healthz` on the internal port. The public listener serves only the UI, `/api/*` and WebSocket/SSE endpoints (`/internal/*` and `/mcp` return 404); the internal listener serves `/internal/*`, `/mcp`, `/healthz` and `/readyz`.

**Sandboxes must point at the internal listener.** Because the public listener 404s `/internal/*`, the Deployment passes `--hub-url=http://<service>:<internalPort>` when `service.internalPort` is set, so `SESSION_HUB_URL` (and the analyst-mode `SESSION_ANALYST_URL`) in spawned sandboxes name the internal listener. For the same reason, the sandbox NetworkPolicy built by `pkg/k8s` allows egress to the session-hub namespace on the configured hub port (derived from the hub URL) rather than the fixed `SessiondPort`. Without the chart, the same default is derived from `--internal-addr` / `INTERNAL_LISTEN_ADDR` when `--hub-url` is not set; an explicit `--hub-url` whose port does not match the internal listener is rejected at startup. Leave `service.internalPort` unset (default `null`) to keep the single-listener behavior unchanged.

`sandbox.githubApp.*` configures what the `github-auth` sidecar uses to mint the authoring GitHub App token (interactive sessions only; the ConfigMap defaults to `interactive-github-app-config` in the sandbox namespace and the PEM Secret is read from `sandbox.githubApp.secretName`).

The Deployment passes `--spawner=k8s`, `--k8s-namespace`, `--k8s-image-repo`, `--k8s-image-tag`, `--k8s-gateway-url`, `--k8s-model-catalog-configmap`, `--k8s-idle-pause-seconds`, `--k8s-active-deadline-seconds`, and `--wakeup-interval` to session-hub, with `SESSION_GCS_BUCKET`, `SESSION_SINK_TOKEN`, `MCP_TOKENS_FILE`, `K8S_GATEWAY_SECRET`, `K8S_GITHUB_APP_SECRET` / `K8S_GITHUB_APP_CONFIGMAP`, `SESSION_HUB_ALLOWED_HOSTS`, `SESSION_PUBLIC_URL`, `INTERNAL_LISTEN_ADDR` (when `service.internalPort` is set), `SESSION_AUTH_MODE` / `SESSION_AUTH_USER_HEADER` / `SESSION_AUTH_EMAIL_HEADER` / `SESSION_AUTH_ALLOWED_USERS` / `SESSION_AUTH_LOGOUT_URL`, and (for the wake-up watcher) `GITHUB_APP_ID` / `GITHUB_APP_INSTALLATION_ID` / `GITHUB_APP_PRIVATE_KEY_PATH` or `GITHUB_TOKEN` from the values above.

### Optional NetworkPolicy

`networkPolicy.enabled=true` renders a `networking.k8s.io/v1` NetworkPolicy on the `session-hub` pod selector (`app.kubernetes.io/name: session-hub`): traffic to `service.port` is allowed from `networkPolicy.publicIngressNamespaces` only, and traffic to `service.internalPort` (or `service.port` when the listener is not split) is allowed from `networkPolicy.internalIngressNamespaces` only. The sandbox namespace (`sandboxNamespace`, default `interactive-sessions`) is **always auto-added to the internal rule** (deduplicated): session-hub spawns sandbox pods into it, and those pods reach the hub inbound via `SESSION_HUB_URL` (and, in analyst mode, `SESSION_ANALYST_URL`) — without it the policy would admit gateway/runners namespaces only and every spawned sandbox would lose hub connectivity. Namespaces are matched by their `kubernetes.io/metadata.name` label, so any namespace the gateway runs in (e.g. `envoy-gateway-system`) can be listed. The default (`enabled: false`) renders no NetworkPolicy. When enabled with no public/internal namespaces configured, ingress is denied to everyone except the auto-included sandbox namespace.

### Sandbox Envoy egress (static default, optional dynamic grants)

Envoy (`sandbox.egress.backend: envoy`, the only supported backend after Squid retirement under EGR-00) enforces sandbox egress in every deployment. The default is the single-sidecar static mode (issue #415); `sandbox.egress.dynamicGrants.enabled: true` opts into the dynamic-grants two-sidecar model.

**Upgrading from `backend: squid`:** installs previously pinned to `sandbox.egress.backend: squid` (or `--k8s-egress-backend=squid`) will fail chart rendering and hub startup with a migration error — migrate to static `envoy` (the default, no `EgressGrant` CRD or central proctor required) or `envoy` with `sandbox.egress.dynamicGrants.enabled: true` where the CRD and proctor are deployed.

**Upgrading from the envoy dynamic-grants model (issue #422):** installs that already ran `sandbox.egress.backend: envoy` with the dynamic two-sidecar model (the pre-#415 default) and the default `approvals: patch` do **not** fail the upgrade: the chart renders cleanly in the new static Envoy mode (`dynamicGrants.enabled: false` is the default) — the decision-point RBAC/ServiceAccount disappear, `NetworkPolicy/sandbox-isolation` drops the Kubernetes-API/proctor rules, and hub-side `EgressGrant` CR patches keep succeeding while no decision-point watches them, so approvals appear to work but nothing enforces them. To preserve decision-point/proctor enforcement, **set `sandbox.egress.dynamicGrants.enabled: true`** (and keep the `EgressGrant` CRD + central proctor deployed) before upgrading. The chart emits a render-time WARNING when `kubernetesApiCidrs` (a dynamic-grants-only knob) is set while dynamic grants are off; `gate*` values render a NOTE instead, since EGR-01 gating is fully supported in static mode — the NOTE only asks for `dynamicGrants.enabled: true` if you previously ran the pre-#415 dynamic model. Pure-default legacy installs render without any signal — this note is the authoritative upgrade step. `approvals: rpc` is the one combination that fails the render instead of downgrading.

#### Static Envoy egress mode (default)

With `sandbox.egress.dynamicGrants.enabled: false` (the default; hub flag `--k8s-egress-dynamic-grants` / `K8S_EGRESS_DYNAMIC_GRANTS`), the hub renders a **static Envoy bootstrap** (`egresswire.RenderStaticBootstrap`) that enforces the egress allowlist inside the bootstrap itself: one virtual host per allowlisted domain (defaults `github.com`, `*.github.com`, `*.githubusercontent.com`, …), SNI-checked CONNECT tunnels, and the ratified `403 EGRESS_HOST_NOT_ALLOWED` direct response for everything else. The sandbox pod runs a **single envoy sidecar** (no decision-point): no `EgressGrant` CRD, no central proctor, and no Kubernetes API egress rule in `NetworkPolicy/sandbox-isolation` — the policy keeps only the scoped-DNS, gateway/hub, external-443 (or gate) rules — and the pod carries no ServiceAccount and no automounted API token. Everything envoy-only keeps working in this mode: EGR-01 gating (`gate*`, `gateDNSServers` resolver pinning included) and the EGR-14a in-pod credential proxy (`egress-creds` volume mounted in envoy only). Legacy Squid-style leading-dot allowlist entries (`.github.com`) are rejected by the hub with a "use `*.example.com`" error. Flip `sandbox.egress.dynamicGrants.enabled: true` to opt into the two-sidecar dynamic-grants model below; while it stays false the chart renders no decision-point RBAC and the hub leaves the decision-point/proctor/`kubernetesApiCidrs` flags unrendered (inert), and `approvals: rpc` fails the render (it needs the proctor channel).

The dynamic-grants two-sidecar model renders as:

- **`decision-point` native sidecar (`cmd/decision-point`):** serves `ext_proc` on a pod-private Unix domain socket (`/var/run/decision-point/extproc.sock` via `--extproc-unix-socket`; no TCP ext_proc port — envoy dials the socket through its `pipe:` cluster), enforces the allowlist + dynamic `EgressGrant` CRs watched from `sandboxNamespace`, and escalates unknown hosts to the central proctor (`sandbox.egress.proctorAddress`, default `agentrunner-envoyegress.agentrunner-egress.svc.cluster.local:8443`). Receives a projected `kube-api-token` mount (`get`/`list`/`watch` on `egressgrants` via the chart's release-prefixed `ServiceAccount/<prefix>-decision-point` + `Role`/`RoleBinding` `<prefix>-agentrunner-envoyegress-decision-point`, where `<prefix>` is `<release name>-<fullname>` (chart helper `k8s-agents.envoySandboxPrefix`; `<fullname>` defaults to `session-hub`, so a release named `my-release` renders `my-release-session-hub-decision-point`)); the `agent` container keeps zero Kubernetes API credentials (`automountServiceAccountToken: false`). Since decision-point v0.2.0 the proctor channel is mandatory TLS + TokenReview: the sidecar receives `--proctor-ca=/etc/envoyegress/proctor-ca/ca.crt` (read-only mount of the `ca.crt` key from `sandbox.egress.proctorCAConfigMap`, default `proctor-ca`) and `--proctor-token=/var/run/secrets/agentrunner/proctor-token/token` (projected token, audience `sandbox.egress.proctorTokenAudience`, default `agentrunner-egress-proctor`, 1h expiry) — both mounted **only** into the `decision-point` container, never into `envoy`, `github-auth`, or the agent container. The default image is version-pinned to `ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0` (`sandbox.egress.decisionPointImage`) so clusters don't silently track `:latest`.

**Resource naming / blast radius (issue #368):** all envoy-backend objects in `sandboxNamespace` are prefixed with `<release name>-<fullname>` so multiple k8s-agents releases — even default-value ones with no `nameOverride`/`fullnameOverride` — (or other egress-stack consumers) sharing a namespace do not collide: the chart owns `<prefix>-decision-point` (ServiceAccount) and `<prefix>-agentrunner-envoyegress-decision-point` (Role/RoleBinding), and the hub creates `<prefix>-sandbox-envoy-bootstrap` / `<prefix>-decision-point-server-options` ConfigMaps (matching names passed via `--k8s-*` hub flags) (overridable via `--k8s-envoy-bootstrap-configmap`, `--k8s-decision-point-server-options-configmap`, `--k8s-decision-point-serviceaccount` / the matching `K8S_*` env vars; defaults keep the unprefixed names for non-chart deploys). Within one release, all sandboxes share the single decision-point ServiceAccount, so any sandbox pod in the release can mount it — acceptable today because the Role grants only `get/list/watch` on `agentrunner.wrossmorrow.org` `egressgrants` in `sandboxNamespace`, but it means cross-release grants are readable-adjacent by design; per-release ServiceAccounts prevent *ownership* collisions (one release's Helm apply or hub `ensureConfigMap` can no longer rebind another release's SA/Role/ConfigMaps).
- **`envoy` native sidecar (`envoyproxy/envoy:v1.40-latest`):** explicit `HTTP_PROXY`/`HTTPS_PROXY` (`127.0.0.1:10000`) forward proxy with `CONNECT` + `dynamic_forward_proxy`, returning `x-agentrunner-egress-*` denial headers and structured `403` bodies on rejected hosts.

**Cluster prerequisites:** install the `EgressGrant` CRD (`agentrunner.wrossmorrow.org/v1alpha1`) and central proctor deployment (`agentrunner-egress` namespace) from `wrossmorrow/github-agent-runner` (Helm chart `oci://ghcr.io/wrossmorrow/charts/agentrunner-egress-proctor`; the decision-point image ships from the same repo). The proctor must serve TLS gRPC on `:8443` with `--auth-mode=required` (TokenReview, audience `agentrunner-egress-proctor`), and its install must distribute the `proctor-ca` ConfigMap (`ca.crt`) into `sandboxNamespace` **before** sandbox pods roll (the chart distributes the CA into its configured namespace list — mirroring the installer's `TLS_DISTRIBUTION_NAMESPACES` — or use a trust-manager Bundle; upstream chart README): decision-point v0.8.0+ **fails at startup** without the `--proctor-ca`/`--proctor-token` pair, and a stale plaintext caller fails the TLS handshake and degrades to fail-closed denials. Both names are cluster-shared and never release-prefixed; override via `sandbox.egress.proctorCAConfigMap` / `sandbox.egress.proctorTokenAudience` (or `--k8s-egress-proctor-ca-configmap` / `--k8s-egress-proctor-token-audience`, `K8S_EGRESS_PROCTOR_CA_CONFIGMAP` / `K8S_EGRESS_PROCTOR_TOKEN_AUDIENCE`). If your cluster exposes a private/RFC1918 Kubernetes API endpoint, set `sandbox.egress.kubernetesApiCidrs` to its `/32` CIDR(s) (`kubectl get endpoints kubernetes`) so `decision-point` can reach it through `NetworkPolicy/sandbox-isolation` (when empty, the policy renders the unroutable `192.0.2.1/32` placeholder so RFC1918 API endpoints remain blocked; public-IP API endpoints already match the external TCP 443 rule).

**Upgrading a dynamic-mode install from pre-v0.8.0 (issue #452):** the decision-point stack (CRD, proctor, decision-point image) moved from `wrossmorrow/agentrunner-envoyegress` to `wrossmorrow/github-agent-runner` (proctor chart `agentrunner-egress-proctor`, decision-point image `ghcr.io/wrossmorrow/agentrunner-egress-decision-point`), and the `EgressGrant` CRD's API group moved from the pre-v0.8.0 group to `agentrunner.wrossmorrow.org/v1alpha1` with no conversion webhook, so old-group objects do not convert and installs still scoped to the old group fail closed until migrated. Migration order: (1) upgrade the proctor install to the `agentrunner-egress-proctor` chart, (2) install the new-group `EgressGrant` CRD, (3) re-issue `EgressGrant`s — pre-existing old-group grants are lost and must be recreated by fresh escalations, (4) roll the hub and sandbox pods so they watch/patch the new group. The chart's `<prefix>-agentrunner-envoyegress-decision-point` Role/RoleBinding names are unchanged (historical k8s-agents resource names) — only their `apiGroups` entry moved.

**Approving via the proctor RPC (`sandbox.egress.approvals: rpc`, issue #390):** by default the hub decides `EgressGrant` escalations by JSON-patching the CR itself (`approvals: patch`). With `sandbox.egress.dynamicGrants.enabled: true` + `sandbox.egress.approvals: rpc`, approve/deny decisions route through the central proctor's `EgressService` Approve/Deny instead (the chart render fails fast on `approvals: rpc` when dynamic grants are off rather than silently downgrading to patch mode). Rollout checklist:

1. **CA distribution:** add the hub's namespace (default `session-system`) to the proctor install's `TLS_DISTRIBUTION_NAMESPACES` so `ConfigMap/proctor-ca` is distributed there too — the hub mounts it at `/etc/proctor-ca/ca.crt` (`--k8s-egress-proctor-ca-file`).
2. **Reachability:** confirm the hub pod can reach the proctor on `:8443` (TLS gRPC, `--auth-mode=required`); the hub mounts a projected ServiceAccount token (audience `sandbox.egress.proctorTokenAudience`, 1h expiry) at `/var/run/secrets/agentrunner/proctor-token/token` (`--k8s-egress-proctor-token-file`).
3. **RBAC:** in `rpc` mode the chart adds the `approve`/`deny` custom verbs to the per-namespace `-egress-grants` Role (the proctor's per-RPC SubjectAccessReview checks them). Alternative: bind upstream's unbound `agentrunner-envoyegress-approver` ClusterRole to the hub SA as a cluster-level manual step instead — the chart picks the namespace-scoped verbs by default, so no manual binding is needed.
4. **Flip + rollback:** `--set sandbox.egress.approvals=rpc` redeploys the hub; rollback is setting it back to `patch` (or unset) — the patch path keeps deciding grants unchanged, and `approvals=patch` renders no RPC-mode volumes/args/verbs at all.

**Egress-gate outer-tunnel gating (`sandbox.egress.gate*`, issue #394):** setting `sandbox.egress.gateAddress` (e.g. `egress-gate.egress-gate.svc.cluster.local:9443`) turns on EGR-01 gating: SNI-validated CONNECT tunnels hop through the in-pod Envoy credential-injector to the cluster egress-gate Service (mTLS + projected gate token) instead of dialing upstream directly. All four gate values empty/unset = gate off with a byte-identical render. Supporting values (hub flags `--k8s-egress-gate-*` / `K8S_EGRESS_GATE_*` env vars): `gateCAConfigMap` (defaults to `egress-gate-ca` when gating is on), `gateAudience` (defaults to `agentrunner-egress-gate` when gating is on — must match the egress-gate install's TokenReview audience), and `gateDNSServers` (required with `gateAddress`; comma-separated cluster resolver IPv4 literals). Any gate knob set without `gateAddress` fails hub startup rather than silently dropping the gate. Rollout prerequisites:

1. **CA distribution:** distribute the gate CA ConfigMap (`ca.crt`, name `sandbox.egress.gateCAConfigMap`) into `sandboxNamespace` **before** sandbox pods roll — in-pod Envoy pins it as the trusted CA for the gate's serving certificate.
2. **Reachability:** the gate Service must be reachable from sandboxes on its port; the hub-rendered sandbox NetworkPolicy carries a dedicated egress-gate rule derived from the gate address.
3. **DNS scoping:** `gateDNSServers` must list the cluster resolver IPv4 literals the gate's scoped DNS rule admits (`/32`s) — gating pins `dnsPolicy: None`, so an empty list leaves pods with no resolver at all.
4. **Flip + rollback:** set the `gate*` values in the platform values overlay to flip gating on per environment; unset them again to roll back (the gate-off render is unchanged from the pre-#394 chart).

**Bearers via the in-pod credential proxy (`sandbox.gatewaySecretName`, EGR-14a, issues #406 / #407):** on the `envoy` backend, the gateway bearer and the hub-side bearers never ride the `agent` container. The hub renders the sandbox bootstrap with a loopback `127.0.0.1:10001` `credential_proxy` listener whose per-endpoint routes (`/gateway`, `/session-sink`, and — for analyst sessions — `/analyst`) hop through an `envoy.filters.http.credential_injector` (file-backed SDS, pinned `trusted_ca` + SNI for `https://`); each endpoint's Secret key and its `sds-<slug>.yaml` SDS document are projected together into an `egress-creds` volume mounted read-only in the `envoy` container ONLY. The env rewrite: `AGENT_GATEWAY_URL` → `http://127.0.0.1:10001/gateway<basePath>` (base path preserved byte-exactly, `AGENT_GATEWAY_TOKEN` dropped); `SESSION_HUB_URL` → `http://127.0.0.1:10001/session-sink<basePath>` (`SESSION_HUB_TOKEN` dropped — pi-sessiond's archive uploads hop through the proxy); analyst sessions get `SESSION_ANALYST_URL` → `http://127.0.0.1:10001/analyst` (`SESSION_ANALYST_TOKEN` dropped). The per-session token Secret carries three bearers: `token` (session-sink ingest), `rpc-token` (daemon RPC — `PI_SESSIOND_TOKEN` references it, since the upload token no longer rides the agent env; the hub resolves it via `PodSpawner.LookupRPCToken`), and `analyst-token` (analyst hop). With no endpoint configured the injection is a strict no-op (byte-identical bootstrap, legacy env behavior — no `rpc-token` is stored either). With EGR-01 gating enabled, the gateway target must match what the rendered NetworkPolicy permits: loopback, or a service in the gateway namespace on tcp/8080 (`<svc>.<gatewayNamespace>.svc[.cluster.local]:8080`); the hub-side endpoint hosts must be loopback or cluster-service DNS (the policy's hub egress rule covers them) — gated egress carries only raw CONNECT tunnels and cannot carry the per-request injected `Authorization` header, so anything else fails closed at endpoint resolution (`Validate()` / `Spawn`).

**Upgrade note (from hubs predating the #414 change):** the hub-side per-endpoint SDS secret names are now deployment-stable (`sandbox-session-sink-token`, `sandbox-analyst-token`) and the shared `sandbox-envoy-bootstrap` ConfigMap carries only kind-invariant, spec-independent content (issue #413), so steady-state spawns never rewrite it again. But the first post-upgrade spawn flips the CM bytes once: sandbox pods started **before** the upgrade run a bootstrap whose `credential_injector` still references the old per-session SDS names, and kubelet re-syncs the rewritten `sds-*.yaml` files under them — in-flight pods transiently lose session-sink/analyst credential injection (archive uploads 401) until they are recreated. When this ships, drain or restart in-flight sandboxes (e.g. delete the running pods in `sandboxNamespace`) alongside the hub upgrade; the steady state self-heals and no further CM churn follows.

`extraEnv` appends additional entries to the `session-hub` container `env` list without forking the Deployment template — each entry is a YAML map rendered as-is (`{ name: FOO, value: bar }`, or a `valueFrom` secretKeyRef).

### Accessing the UI (zero ingress)

```bash
just ui                    # kubectl port-forward svc/session-hub -> http://127.0.0.1:8787
just ui --open             # also open the browser (cmd/k8s-agents ui)
```

`just ui` runs `go run ./cmd/k8s-agents ui --port 8787`, which `kubectl port-forward`s `svc/session-hub` (namespace `session-system`, default) to `127.0.0.1:8787` with auto-reconnect — no ingress, no LoadBalancer. A health watchdog polls `http://127.0.0.1:8787/api/health` every 5s (after a ~10s startup grace) and kills the port-forward if it fails 3 times consecutively, so the tunnel self-heals after laptop sleep/wake or a `session-hub` rollout — no manual Ctrl+C/re-run needed. Flags: `--port`, `--remote-port`, `--namespace`, `--service`, `--context`, `--open`. Pass `--context <ctx>` and extra args through: `just ui --context <ctx>`.

## Deploying behind OAuth-ready ingress

Use this guide when session-hub is reachable from browsers only through an authorized ingress / gateway (e.g. Envoy Gateway + `oauth2-proxy` with GitHub/Google OAuth, Envoy OIDC, or IAP). Three pieces must line up:

### 1. The gateway must authenticate and strip client-supplied identity headers

`auth.mode: proxy-headers` is a fail-closed **trust-the-proxy** contract: session-hub reads identity directly from the headers it receives and trusts them without further validation. Before forwarding a request, the gateway must:

- Strip or override any **client-supplied** identity headers — `X-Forwarded-User` / `X-Forwarded-Email` (or the `auth.userHeader` / `auth.emailHeader` names you configure) — and inject the identity from its own OAuth/OIDC auth layer.
- Never forward a client-supplied value verbatim: if the gateway passes `X-Forwarded-User` straight through from the client, any client that can reach the public listener can forge an identity and bypass both the `401` gate and the `403` allowlist.

This contract applies to every route on the public listener (UI, `/api/*`, WebSocket/SSE), not just browser traffic, and fail-closed means a missing/empty identity is rejected (`401`) — never trusted.

### 2. session-hub gates the public listener on the configured headers

The chart renders `SESSION_AUTH_MODE` / `SESSION_AUTH_USER_HEADER` / `SESSION_AUTH_EMAIL_HEADER` / `SESSION_AUTH_ALLOWED_USERS` / `SESSION_AUTH_LOGOUT_URL` from `auth.*`:

- Missing/empty user header → `401` (the user value falls back to the email header value).
- Optional `auth.allowedUsers` allowlist (empty = any authenticated principal) → `403` on mismatch; entries match the resolved user **or** email, case-insensitively.
- `/internal/*`, `/mcp`, and health endpoints are never gated — they keep their own bearer tokens / no auth.

### 3. The gateway and session-hub agree on the public origin

Set `publicUrl` to the public base URL the hub is served at (e.g. `https://agents.example.com`). session-hub then validates WebSocket/SSE `Origin` headers against that origin (scheme + host) and rejects mismatches with `403`, and adds the public host to the `Host`-header allowlist (so no extra `allowedHosts` entry is needed). Keep the gateway's forwarded scheme/host consistent with `publicUrl` — absolute URLs are built from `X-Forwarded-Proto` / `X-Forwarded-Host` where they are constructed.

### values.yaml recipe

Merge the following into your deployment's values (`helm upgrade --install k8s-agents oci://ghcr.io/wrossmorrow/charts/k8s-agents -f <values.yaml>`); everything else (`gcs.bucket`, `sandbox`, `modelCatalog`, …) is unchanged:

```yaml
auth:
  mode: proxy-headers
  userHeader: X-Forwarded-User
  emailHeader: X-Forwarded-Email
  allowedUsers:
    - alice@example.com
    - bob
  logoutUrl: /oauth2/sign_out
publicUrl: https://agents.example.com
service:
  internalPort: 8788 # optional; see "Split listener" below
networkPolicy:
  enabled: true
  publicIngressNamespaces:
    - envoy-gateway-system
  internalIngressNamespaces:
    - actions-runners
```

- `publicIngressNamespaces` lists the namespace the gateway runs in (matched by the `kubernetes.io/metadata.name` label) — it is the only ingress allowed to reach the public port (`service.port`, default `8787`).
- `internalIngressNamespaces` lists namespaces allowed to reach the internal port (`service.internalPort`, or `service.port` when the listener is not split). The sandbox namespace (`sandboxNamespace`, default `interactive-sessions`) is **always auto-added** to this rule (deduplicated) — session-hub spawns sandbox pods into it, and those pods reach the hub inbound via `SESSION_HUB_URL` / `SESSION_ANALYST_URL`. Do not list it by hand; it would be redundant (the NetworkPolicy template dedupes).
- `allowedUsers` entries match either the user or the email, case-insensitively — leave the list empty to allow any authenticated principal.
- `logoutUrl` is surfaced to the UI: the header shows the signed-in user, and a sign-out link when it is set (typically the gateway sign-out path, e.g. `/oauth2/sign_out` — a relative URL works because the UI is same-origin). Without it, the UI shows only the signed-in user.
- With `networkPolicy.enabled: true` and no public/internal namespaces configured, ingress is denied to everyone except the auto-included sandbox namespace.

### Optional: split listener

Set `service.internalPort` (e.g. `8788`) to run a second listener alongside the public one. The Deployment then runs `INTERNAL_LISTEN_ADDR=0.0.0.0:<internalPort>`, the Service exposes a named `internal` port, and the readiness/liveness/startup probes target `/healthz` on the internal port:

- **Public listener** (`service.port`, default `8787`): UI + `/api/*` + WebSocket/SSE endpoints. `/internal/*` and `/mcp` are not mounted and return 404 — the internal listener is unreachable from browsers by construction, not just by policy.
- **Internal listener** (`service.internalPort`, e.g. `8788`): `/internal/*`, `/mcp`, `/healthz`, `/readyz`. Spawned sandboxes are pointed at it via `--hub-url=http://<service>:<internalPort>`, so `SESSION_HUB_URL` (and the analyst-mode `SESSION_ANALYST_URL`) name the internal listener; an explicit `--hub-url` whose port does not match the internal listener is rejected at startup.

Leave `service.internalPort` unset (default `null`) to keep the single-listener behavior (everything on port `8787`, `/internal/*` included, readiness/liveness on `/api/health`; the `startupProbe` uses `/healthz`, which is served on the single listener too).

### Verification

```bash
helm template charts/k8s-agents --namespace session-system -f <values.yaml> > /dev/null
just check
```

## Local Development & Verification

```bash
just check                          # fmt-check + vet + build + go test -race -shuffle=on ./... + node --test ui/app.test.mjs
just dev                            # session-hub + LocalSpawner (testdata/fake-pi.mjs), http://127.0.0.1:8787
node --test ui/app.test.mjs         # UI slash-command / Escape / Stop-button tests (node:test)
helm lint charts/k8s-agents         # chart lint (also runs in CI)
```

`just dev` builds `.dev/bin/pi-sessiond` and `.dev/bin/session-hub` and starts session-hub with `--store-dir .dev/store`, `--work-dir .dev/work`, and the fake `pi` binary in `testdata/fake-pi.mjs`. Spawner modes are `local` (spawns child processes; used by `just dev`) and `k8s` (GKE Autopilot `K8sPodSpawner`).

**Security note (local mode):** the `LocalSpawner` scrubs hub/cloud/GitHub credentials from child subprocesses — `SESSION_HUB_TOKEN`, `SESSION_SINK_TOKEN`, `SESSION_ANALYST_TOKEN`, `MCP_TOKENS_FILE`, `SESSION_HUB_MCP_TOKENS`, `AGENT_GATEWAY_TOKEN`, `GITHUB_TOKEN` / `GH_TOKEN`, `GITHUB_APP_*`, `PI_SESSIOND_TOKEN`, `GOOGLE_APPLICATION_CREDENTIALS`, plus `AWS_`, `WEB_AWS_`, `GCP_`, `CLOUDSDK_` and `INFISICAL_` prefixes — so `pi` tool calls never inherit the control plane's credentials (matching the K8s isolation where sandboxes hold no cloud IAM).

## Repository Layout

| Path | What it is |
| --- | --- |
| `cmd/session-hub` | Control-plane server (spawner, ingest, analyst API, MCP, wake-up watcher, SPA) |
| `cmd/pi-sessiond` | Headless per-sandbox daemon (supervises `pi --mode rpc`, uploads parts/bundles, manages pause/close) |
| `cmd/k8s-agents` | Developer CLI (`k8s-agents ui` zero-ingress tunnel) |
| `pkg/hub` | HTTP routes, session index, wake-up watcher, MCP server, ingest, tokens, spawner interface |
| `pkg/k8s` | GKE Autopilot pod renderer (up-to-3-container sandbox, NetworkPolicy, token secrets) |
| `pkg/sessions` | Lifecycle state machine, store backends (DirStore / HTTP / GCS), uploader, transcripts |
| `pkg/hub/state` | Session-metadata state layer (`SessionStateStore`): blob-backed `BlobStateStore` + Postgres `PostgresStateStore` (pgx/v5, embedded migrations; integration tests are gated on `TEST_DATABASE_URL`, unset in CI) |
| `pkg/hub/events` | Durable hub event log behind GET /api/hub/events SSE: `EventLog` interface, in-memory `MemoryEventLog` ring buffer, Postgres `PostgresEventLog` (partitioned `hub_events` table + LISTEN/NOTIFY + fallback poll for cross-replica fan-out and `Last-Event-ID` replay) |
| `pkg/piconfig` / `pkg/pirpc` | Model catalog + env scrubbing / RPC client |
| `ui/` | Zero-build embedded SPA (sessions inbox, live streaming, fork modal) |
| `charts/k8s-agents` | Helm OCI chart (Deployment, Service, RBAC, ConfigMaps, Namespace) |
| `images/sandbox/Dockerfile` | Thin sandbox image layered on `agentrunner-<toolchain>` |
| `ext/session-attribution` | `pi` extension stamping `x-session-id` / `x-session-name` / `x-session-kind` / `x-github-repo` / `x-github-pr` |
| `agents/base.md`, `agents/analyst.md` | System prompts for interactive and read-only analyst sessions |

## More

- Issues & PRs: issues are tagged `ready-for-agent` and are handled by the auto-fix workflows in `.github/workflows/`.
- Helm chart is published to `oci://ghcr.io/wrossmorrow/charts/k8s-agents` by `.github/workflows/containers.yml`.
