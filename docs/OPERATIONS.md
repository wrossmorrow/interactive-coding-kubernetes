# Operations Guide

Operator runbook for a production `interactive-coding-kubernetes` deployment:
the Helm OCI install and the value groups operators change most, the
`agentrunner-egress-proctor` v0.8.0 CRD migration, the `scripts/` admin tools,
and troubleshooting for the failure modes that generate the most pager noise.

Everything here is verified against the tree: `charts/k8s-agents/values.yaml`,
`pkg/hub/egressgrants.go`, `pkg/k8s/credentialproxy.go`, and `pkg/hub/tokens.go`.

## Helm OCI install + values reference

### Install

The chart (`charts/k8s-agents`) installs the session-hub Deployment
(`session-system` namespace), a ClusterIP Service (`session-hub:8787`), the
`interactive-sessions` Role/RoleBinding, the model-catalog ConfigMap, and
(optionally) the GitHub App ConfigMap:

```bash
helm upgrade --install k8s-agents oci://ghcr.io/wrossmorrow/charts/k8s-agents \
  --namespace session-system --create-namespace \
  --set gcs.bucket=<your-session-archive-bucket>
```

`gcs.bucket` is the GCS bucket for session archives (sessions, parts,
workspace bundles). Empty = local DirStore fallback (local dev only).

### Session storage backends

The chart renders the session-archive storage backend from first-class values;
each is mutually exclusive with the others (the hub binary fails fast at
startup if multiple store flags are set — set at most one):

| Backend | Chart values | Hub env vars | Identity wiring (via `serviceAccount.annotations`) |
| --- | --- | --- | --- |
| GCS (default on GKE) | `gcs.bucket` | `SESSION_GCS_BUCKET` | GKE Workload Identity: `iam.gke.io/gcp-service-account: <sa>@<project>.iam.gserviceaccount.com` |
| S3 / S3-compatible (e.g. MinIO) | `s3.bucket`, `s3.endpoint` (optional), `s3.forcePathStyle` (optional) | `SESSION_S3_BUCKET`, `SESSION_S3_ENDPOINT`, `SESSION_S3_FORCE_PATH_STYLE` | IRSA on EKS: `eks.amazonaws.com/role-arn: arn:aws:iam::<account>:role/<irsa-role>` |
| Azure Blob Storage | `abs.accountUrl`, `abs.container`, `abs.endpoint` (optional, e.g. Azurite) | `SESSION_ABS_ACCOUNT_URL`, `SESSION_ABS_CONTAINER`, `SESSION_ABS_ENDPOINT` | Azure Workload Identity (federated): `azure.workload.identity/client-id: <client-id>` + `azure.workload.identity/use: "true"` (plus the AKS federated pod-identity prerequisites) |
| DirStore (local dev only) | none set | none (`--store-dir` fallback) | none |

The flags behind the env vars are `--gcs-bucket`, `--s3-bucket`,
`--s3-endpoint`, `--s3-force-path-style`, `--abs-account-url`,
`--abs-container`, and `--abs-endpoint` (see `cmd/session-hub/main.go`).
Identity annotations need no chart plumbing: they ride the existing
templated `serviceAccount.annotations` map in
`charts/k8s-agents/values.yaml`.

### Value groups operators change

The four groups below — `sandbox`, `sessionSink`, `auth`, and `hub` — are the
core deploy surface and are maintained here. The remaining value groups
(`mcp`, `wakeup`, `deploymentIngest`, `modelCatalog`, `sandboxNamespace`, `publicUrl`,
`extraEnv`, `networkPolicy`, release-level controls) get a compact reference
in the second table below, with full per-value semantics in the comments of
`charts/k8s-agents/values.yaml`.

| Section | Purpose |
| --- | --- |
| `sessionSink` | `{ secretName, secretKey, optional }` — shared bearer secret for ARC v2 `POST /internal/archive`. Defaults to optional. |
| `sandbox` | `imageRepository` / `imageTag` (thin `k8s-agents-sandbox-<toolchain>` images), `gatewayEndpoint`, `gatewaySecretName`, `idlePauseSeconds`, `activeDeadlineSeconds` (pod-level activeDeadlineSeconds backstop, 0 disables; issue #434), `modelCatalogConfigMap`, `egress.{backend, dynamicGrants.enabled, envoyImage, decisionPointImage, proctorAddress, proctorCAConfigMap, proctorTokenAudience, approvals, grantTTL, kubernetesApiCidrs, gateAddress, gateCAConfigMap, gateAudience, gateDNSServers}`, `githubApp.{enabled, secretName, configMapName, createConfigMap, appId, installationId}`. |
| `auth` | `{ mode, userHeader, emailHeader, allowedUsers, logoutUrl }` — trusted-proxy identity contract. `mode: none` (default) keeps local/dev behavior; `mode: proxy-headers` gates all public UI/API/SSE routes on the configured user header (401 if missing, 403 if not in `allowedUsers`). Set `userHeader` / `emailHeader` to the ingress-injected header names (defaults `X-Forwarded-User` / `X-Forwarded-Email`). **Prerequisite:** the gateway must strip or override client-supplied identity headers and inject identity from its own auth layer — never forward client-supplied `X-Forwarded-User` / `X-Forwarded-Email` (or the configured names) verbatim, or any client that can reach the public listener can forge an identity and bypass both the 401 gate and the 403 allowlist. |
| `users` | Unified user onboarding list (issue #852): `{ github (required), slack?, admin? }` entries merged at render time into `SESSION_AUTH_ALLOWED_USERS` (union with `auth.allowedUsers`), `SESSION_AUTH_ADMIN_USERS` (union with `auth.adminUsers`), `SLACK_ALLOWED_USERS` and `SLACK_USER_MAP` (unions with `notify.slack.allowedUsers` / `notify.slack.userMap`). Empty by default (renders match the flat-field env values); malformed entries and ambiguous overlaps with the flat fields fail the render. |
| `oauth2Proxy` | Opt-in bundled oauth2-proxy front end for the hub's public listener (issue #853): `{ enabled, image.{repository,tag}, existingSecret, githubOrg, extraArgs }`. Default tag `v7.8.1` (pinnable via `image.tag`); the render pins the TLS/SSE hardening flags (`--reverse-proxy`, `--pass-host-header`, `--flush-interval=100ms` for the `/api/events` SSE stream, explicit cookie flags, `--skip-provider-button`) and `extraArgs: []` appends operator flags verbatim (issue #861). With `publicUrl` set it adds `--redirect-url=<publicUrl>/oauth2/callback` (list this exact URL in the GitHub App's Authorization callback URLs) and `--cookie-secure=true` for `https://` origins. Default `enabled: false` renders nothing (byte-identical chart). When enabled, `auth.mode=proxy-headers` is required (the render fails otherwise: only that mode makes the hub consume the injected `X-Forwarded-User`/`X-Forwarded-Email`), and `existingSecret` (keys `client-id` / `client-secret` / `cookie-secret`, wired via secretKeyRef) and a user gate are both required — either `githubOrg` (`--github-org`) or identities from `users:` / `auth.allowedUsers` (`--github-user` allowlist, one flag per login); missing either fails the render. `POST /webhooks/github` is exempted via `--skip-auth-route`, and with `networkPolicy.enabled` the hub NetworkPolicy admits the oauth2-proxy pods on `service.port`. Point your ingress at the `session-hub-oauth2-proxy` Service (:4180). |
| `hub` | `replicas` (default 1; multi-replica hub controls live here), `tokenSigningKey.{existingSecret,secretKey}` — injects `SESSION_TOKEN_SIGNING_KEY` from an existing Secret (consumed by the hub for stateless per-session token verification across replicas; pair with `postgres.enabled` when `replicas > 1`), `startupProbe.{enabled,failureThreshold,periodSeconds}` — gates liveness/readiness until cold-start migrations/backfill finish (`/healthz`). |

### Remaining value groups (compact reference)

Per-value defaults and semantics are commented inline in
`charts/k8s-agents/values.yaml`.

| Section | Purpose |
| --- | --- |
| `mcp` | `{ tokensSecretName, tokensSecretKey, optional }` — mounts a Secret of repo-scoped MCP tokens and sets `MCP_TOKENS_FILE` for the read-only `POST /mcp` endpoint (file source only; inline `SESSION_HUB_MCP_TOKENS` is also supported on the CLI). |
| `deploymentIngest` | `{ secretName, secretKey, optional }` — bearer secret for CI post-release deployment record ingest (`POST /internal/deployments`, issue #496); empty `secretName` (default) leaves the endpoint inert. Records themselves require `postgres.enabled`: with a cloud object store and no `--database-url` the hub soft-disables them. |
| `wakeup` | `intervalSeconds` (poll interval; 0 disables, chart default 0) plus GitHub credentials for the conditional-ETag PR review wake-up loop: `githubAppSecretName` + `githubAppKeyFile` (preferred; reuses `sandbox.githubApp.appId` / `installationId`) or `githubTokenSecretName` + `githubTokenSecretKey` (static `GITHUB_TOKEN`). |
| `modelCatalog` | `gatewayEndpoint`, `defaultProvider`, `defaultModel`, `models[]` (`provider` / `id` / `name` / `reasoning` / `input` / `contextWindow` / `maxTokens`) — rendered as `models.json` into both the release and sandbox namespaces. |
| `sandboxNamespace` (+ `createSandboxNamespace`) | Where sandbox Pods spawn (default `interactive-sessions`); also where the RBAC Role/RoleBinding is created. |
| `publicUrl` | Public base URL the hub is served at behind a reverse proxy (e.g. `https://agents.example.com`). When set, WebSocket/SSE `Origin` headers are validated against it and its host is added to the Host allowlist. Empty = local/dev. |
| `extraEnv` | List of container `env` entries appended to the `session-hub` container (each entry rendered as a YAML map, e.g. `{ name: FOO, value: bar }` or a `valueFrom` secretKeyRef). |
| `networkPolicy` | `{ enabled, publicIngressNamespaces, internalIngressNamespaces }` — opt-in NetworkPolicy restricting ingress to the `session-hub` pods. `publicIngressNamespaces` lists the gateway namespace(s) allowed to reach the public port (matched by the `kubernetes.io/metadata.name` label); the sandbox namespace (`sandboxNamespace`) is always auto-added to the internal rule (deduplicated) so spawned sandboxes keep hub connectivity. |
| Release-level controls | `serviceAccount` / `rbac` / `service` (incl. `service.internalPort` split listener) / `image` / `resources` / `nodeSelector` / `tolerations` / `affinity` / `allowedHosts` / `podAnnotations` / `replicaCount` (deprecated: use `hub.replicas`). |

### `sandbox.egress.*` detail

`backend: envoy` is the only supported backend (Squid was retired under
EGR-00). The default is the single-sidecar **static** mode;
`dynamicGrants.enabled: true` opts into the two-sidecar dynamic-grants model
(per-pod `decision-point` ext_proc sidecar + central proctor).

| Key | Default | Notes |
| --- | --- | --- |
| `backend` | `envoy` | `squid` fails chart rendering and hub startup with a migration error. |
| `dynamicGrants.enabled` | `false` | Opt-in for the decision-point/proctor model. Pre-#415 dynamic-mode installs that leave this false silently lose enforcement — see the upgrade runbook below. |
| `envoyImage` | `envoyproxy/envoy:v1.40-latest` | Envoy sidecar image. |
| `decisionPointImage` | `ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0` | Version-pinned so clusters don't silently track `:latest`. |
| `proctorAddress` | `agentrunner-envoyegress.agentrunner-egress.svc.cluster.local:8443` | Central proctor (TLS gRPC, `--auth-mode=required`). |
| `proctorCAConfigMap` | `proctor-ca` | Cluster-distributed CA (`ca.crt`) in the sandbox namespace; deliberately **not** release-prefixed. |
| `proctorTokenAudience` | `agentrunner-egress-proctor` | Audience of the projected decision-point token verified by the proctor's TokenReview. |
| `approvals` | `patch` | `patch` = hub JSON-patches the `EgressGrant` CR; `rpc` = decisions route through the proctor's `EgressService` Approve/Deny. `rpc` **fails the render** when `dynamicGrants.enabled` is false. |
| `grantTTL` | `24h` | TTL applied to approvals routed through the proctor rpc path (1s–168h; only used with `approvals: rpc`). |
| `kubernetesApiCidrs` | `[]` | Cluster API `/32` CIDR(s); required for live `EgressGrant` watches against private/RFC1918 API endpoints in dynamic-grants mode. Empty renders the unroutable `192.0.2.1/32` placeholder (see Troubleshooting). |
| `gateAddress` | `""` | EGR-01 outer-tunnel gating: SNI-validated CONNECT tunnels hop through the in-pod Envoy credential-injector to the cluster egress-gate Service. Empty = gate off (byte-identical render). |
| `gateCAConfigMap` | `""` | Gate CA ConfigMap (`ca.crt`) in the sandbox namespace; hub default `egress-gate-ca` when gating is on. |
| `gateAudience` | `""` | Projected sandbox gate token audience; must match the egress-gate install (defaults to `agentrunner-egress-gate` when gating is on). |
| `gateDNSServers` | `[]` | Required with `gateAddress`: comma-separated cluster resolver IPv4 literals pinned in sandbox `dnsConfig` (gating pins `dnsPolicy: None`, so an empty list leaves pods with no resolver). |

Any gate knob set without `gateAddress` fails hub startup rather than
silently dropping the gate. When dynamic grants are off, a set
`kubernetesApiCidrs` emits a render-time WARNING (dynamic-only knob) and the
`gate*` values emit a NOTE (EGR-01 gating is fully supported in static mode).

### `sandbox.githubApp.*` detail

Configures what the `github-auth` sidecar uses to mint the authoring GitHub
App token (interactive sessions only; the ConfigMap defaults to
`interactive-github-app-config` in the sandbox namespace and the PEM Secret is
read from `sandbox.githubApp.secretName`):

| Key | Default | Notes |
| --- | --- | --- |
| `enabled` | `false` | Master switch for the sidecar's authoring token. |
| `secretName` | `interactive-github-app` | Secret holding the App PEM. |
| `configMapName` | `interactive-github-app-config` | Rendered App ID / installation ID ConfigMap. |
| `createConfigMap` | `true` | Chart renders the ConfigMap; set false to manage it yourself. |
| `appId` / `installationId` | `""` | Also reused by the `wakeup` watcher when it points at this App. |

## Slack notifier: Bot Token + Socket Mode secrets (issues #531/#533)

The chart wires two Slack integrations, both opt-in and independent of the
legacy webhook fallback (`notify.slackWebhookUrl` / `notify.existingSecret`):

1. **Bot Token transport** (`notify.slack.botTokenSecret` +
   `notify.slack.channel`): the outbound hub notifier posts via
   `chat.postMessage` (real `thread_ts` threading) instead of an incoming
   webhook. Wins over the webhook URL when both are configured.
2. **Socket Mode command listener** (`notify.slack.appTokenSecret` +
   `notify.slack.allowedUsers` + a channel): inbound `/plan`, `/solve`,
   `/fix`, `/create` and `/audit` slash commands (plus their in-thread
   `!solve`/`!fix`/`!create` message forms, the `!submit [solve|queue]`
   in-thread command that submits a planner session's drafted issue chain in
   dependency order, and the `!close` in-thread command that closes the
   session linked to the thread) plus planner-thread reply
   forwarding
   over an outbound WebSocket. No Ingress needed (outbound to the Slack API
   only). Fail-closed: every command from a member outside the allowlist is
   rejected. `/create` opens a new GitHub issue, so the GitHub App
   installation must hold the `issues: write` permission for that command;
   the listener also needs a channel binding — the Go side enables
   it only when `SLACK_CHANNEL` is set, so the chart renders `SLACK_CHANNEL`
   from `notify.slack.listenerChannel` (falling back to
   `notify.slack.channel`) and the render fails when `appTokenSecret` is set
   without `channel` or `listenerChannel`. Invite the app (bot user) to that
   channel too — `/plan` root messages post there.

**Event allowlist (`notify.filters`).** By default the notifier posts every
recognized hub event. To narrow (or widen) the set, set `notify.filters` to a
comma-separated allowlist (rendered as `SESSION_NOTIFY_FILTERS`); recognized
tokens are `needs-attention`, `closed`, `egress_denied`, `deployment_updated`,
`pr_opened`, `pr_review`, `pr_merged`, `issue_created`, `solve_started`,
`planner_turn_end`, `release_created` and `wave_wrapup` — unrecognized tokens
are ignored at startup. Empty (the default) preserves the binary's built-in
default allowlist: the chart renders no env at all when unset.

**Slack app setup.** Create one Slack app with:

- Bot Token Scopes: `chat:write` (posting events and command replies).
- **Socket Mode enabled**, which mints the App-Level Token with the
  `connections:write` scope (`xapp-…`).
- Event Subscriptions → *Bot events* not required for command listeners;
  enable the interactivity/shortcut events you use and subscribe the bot to
  the target channel.
- Invite the app (bot user) to `notify.slack.channel` (e.g. `C0123456789` or
  `#ops`).

**Allowed-users allowlist.** `notify.slack.allowedUsers` is a
comma-separated list of Slack member IDs (`U0123…,U0456…`), rendered as
`SLACK_ALLOWED_USERS`. Member IDs are not secrets, so plaintext is fine;
empty means every command is rejected.

**Secret layout.** Create the secrets yourself (the chart never creates
them):

```bash
kubectl -n session-system create secret generic slack-bot \
  --from-literal=bot-token='xoxb-…'
kubectl -n session-system create secret generic slack-app \
  --from-literal=app-token='xapp-…'
```

Key names default to `bot-token` / `app-token` and are configurable via
`notify.slack.botTokenSecretKey` / `notify.slack.appTokenSecretKey`. The
render fails when `botTokenSecret` is set without `channel`, `channel` is set
with no token secret at all (the Go notifier rejects a channel without a bot
token), or `appTokenSecret` without `allowedUsers` or without `channel`/
`listenerChannel` — the half-configured listener is never shipped.

**Split-topology placement rule.** The wiring lands on the **ingestor**
Deployment when `hub.ingestor.enabled: true` (the notifier and the command
listener run on the single writer), and on the **main hub** Deployment with
`role=all` when the ingestor is disabled. It **never** renders on `web`
replicas in split mode (web runs no notifier and no command listener) and
needs no NetworkPolicy/Ingress changes: Socket Mode is outbound to the
Slack API through the existing egress path. Related: `webInternalUrl`
(`SESSION_HUB_WEB_INTERNAL_URL`, issue #532) renders on the ingestor only —
the ingestor dispatches create/prompt to a web replica because it builds no
Spawner of its own. Those dispatches authenticate with a shared bearer:
set `webInternalDispatchTokenSecret` (an existing Secret whose
`webInternalDispatchTokenKey`, default `token`, holds the value) and the
chart renders `SESSION_INTERNAL_DISPATCH_TOKEN` on **both** the web and the
ingestor tier — the ingestor presents it, the web replica only serves
`/internal/sessions` when its own copy matches. `webInternalUrl` without the
secret fails the render, and the URL must target the web tier's internal
listener port, which only exists when `service.internalPort` is set (the
`:8788` example above assumes `service.internalPort: 8788`). The ingestor
Deployment runs in the **release namespace**, so with
`networkPolicy.enabled: true` that namespace must be allowed on the web
pods' internal port; the chart auto-includes it in the internal-ingress rule
whenever `webInternalUrl` is set (mirroring the sandboxNamespace
auto-include). Without the auto-include you would need
`networkPolicy.internalIngressNamespaces` to name the release namespace
yourself, or every ingestor→web dispatch is silently dropped.

### Command-listener extras: auto-resume, reactions, and the LLM tier

The inbound listener carries three opt-in feature groups beyond the slash
and in-thread commands above; all are inert by default and configurable via
the hub flags / env vars below.

**Paused-session auto-resume (`--slack-auto-resume` /
`SESSION_SLACK_AUTO_RESUME`, issue #631).** Off by default. When a
planner-thread reply hits a *paused* session, the hub resumes it via the
internal rejoin dispatch and delivers the prompt through the daemon-wait
retry loop, instead of only replying in-thread with the resume link. Any
resume failure — a closed or automated session, or `role=ingestor` without
`--web-internal-url` where the in-process rejoin answers 503 — falls back to
the resume-link reply, so the toggle can never make a thread worse than
leaving it off.

**Emoji-reaction draft submission (issue #656).** A `reaction_added` event
on a planner issue-draft message acts on that one draft: 👍 on a draft
message is the natural gesture next to the in-thread `!submit` command.
The shortcode→action map is `--slack-reaction-actions` /
`SLACK_REACTION_ACTIONS` — a comma-separated list of `shortcode=action`
entries (bare Slack shortcodes, no colons; actions are the fixed enum
`create-issue | create-and-solve | request-feedback`, so a reaction can never
escalate beyond the three wired actions). The built-in default map
(`DefaultReactionActions`, applied when the env var is empty) is
`+1=create-issue,white_check_mark=create-and-solve,x=request-feedback,-1=request-feedback`:
`create-issue` submits the reacted-to draft as one issue, `create-and-solve`
submits and starts solving it, and `request-feedback` prompts the planner
session to ask for more details before anything is submitted. Malformed
entries (missing `=`, an empty side, or an unknown action) fail startup.
The surface stays fail-closed like every command: the reacting user must be
in the allowlist (and hold write permission on the repo under
`--auth-repo-scope`), and a reaction on a stale draft message is refused
when the planner re-drafted after it was posted.

**Task-backed drafts (issue #699).** Planner sessions that use the hub's
TaskStore (issue #698) skip the transcript-marker seam entirely: the
planner-turn fan-out renders one Slack message per task from durable task
rows (recording a `slack` notification receipt per post, and `chat.update`
ing those messages in place when the task re-renders), and a reaction on a
task message resolves through the `task_notifications` receipt to the exact
task — no ordinal/fingerprint matching, and submission goes through the task
submit pipeline in dependency order. Legacy zero-task sessions keep the
transcript-parsing render and the seam-key reaction path unchanged, as does
the Submit-as-Issue modal in the Hub UI when `GET /api/sessions/{id}/tasks`
returns no tasks.

**Slack App manifest for reactions.** `reaction_added` delivery requires the
app's event subscription to include the `reaction_added` event with the
`reactions:read` bot scope — add it in the Slack App config UI alongside the
existing `chat:write` scope (the same scope the command replies and draft
messages already use; issue creation itself runs through the GitHub App
installation's `issues: write` permission, not Slack).

**Opt-in stateless LLM features (issues #595/#652).** Two features share one
LLM configuration and are fully disabled (no outbound calls) when
`SLACK_LLM_ENDPOINT` is empty:

| Env var / flag | Default | Meaning |
| --- | --- | --- |
| `SLACK_LLM_ENDPOINT` / `--slack-llm-endpoint` | `""` (off) | OpenAI-compatible base URL (e.g. `http://ai-gateway.ai-gateway.svc.cluster.local:8080/v1`). |
| `SLACK_LLM_MODEL` / `--slack-llm-model` | `""` (required with the endpoint) | Model name; an endpoint without a model leaves both features disabled. |
| `SLACK_LLM_TOKEN` / `--slack-llm-token` | `""` (unauthenticated) | Bearer token for the endpoint; a secret, never logged or quoted in errors. |
| `SLACK_LLM_TIMEOUT` / `--slack-llm-timeout` | `15s` | Per-call bound (a Go duration); an unparseable or non-positive value logs a startup warning and falls back to the 15s default. |

With both endpoint and model configured: the notifier condenses long
`planner_turn_end` replies into a short Slack digest (deterministic facts —
audit verdict and drafted-issue titles/dependencies — are rendered by Go and
never round-trip through the model), and the listener routes
natural-language submit intent ("submit them all and start solving") to the
deterministic `!submit` primitive. Everything fails open: any LLM error,
timeout, or malformed response falls back to today's behavior (the
deterministic notifier render, or plain planner-prompt forwarding).

### `SESSION_HUB_BOT` repository variable

Slack `/solve` and `/fix` commands have the hub post the GitHub comment that
the `agent-solve-issue.yml` / `agent-fix-pr.yml` workflows trigger on. Those
`issue_comment` triggers only fire when the commenter has
`OWNER`/`MEMBER`/`COLLABORATOR` author association **or** matches the
`SESSION_HUB_BOT` repository variable — and the hub bot's login may not carry
that association on your repos. Set the repository variable `SESSION_HUB_BOT`
to the hub bot's login (Settings → Secrets and variables → Actions →
Variables) so those comment triggers fire from the hub bot; empty (default)
means only human collaborators can trigger them, and Slack-initiated
`/solve`/`/fix` will silently never start a run.

## agentrunner-egress-proctor v0.8.0 CRD upgrade runbook

One-time but permanent: an install that skips any step below fails closed
(every escalation denied) or silently loses enforcement.

**Why it exists (issue #452 / commit 61eb030):** the decision-point stack
(CRD, proctor, decision-point image) moved from `wrossmorrow/agentrunner-envoyegress`
to `wrossmorrow/github-agent-runner`, and the `EgressGrant` CRD's API group
moved to `agentrunner.wrossmorrow.org/v1alpha1` (`pkg/hub/egressgrants.go`
declares `EgressGrantAPIGroup = "agentrunner.wrossmorrow.org"`,
`EgressGrantAPIVersion = "v1alpha1"`). There is **no conversion webhook**:
old-group objects do not convert, and installs still scoped to the old group
fail closed until migrated.

### Migration order

1. **Upgrade the proctor install** to the
   `oci://ghcr.io/wrossmorrow/charts/agentrunner-egress-proctor` chart (repo
   `wrossmorrow/github-agent-runner`; the decision-point image
   `ghcr.io/wrossmorrow/agentrunner-egress-decision-point` ships from the
   same repo).
2. **Install the new-group `EgressGrant` CRD**
   (`agentrunner.wrossmorrow.org/v1alpha1`). No conversion webhook is
   involved — the old-group CRD and the new one are independent objects.
3. **Re-issue grants.** Pre-existing old-group grants are **lost** and must
   be recreated by fresh escalations (a denied host records a new pending
   grant; approvals happen via the hub UI or `approvals: rpc`).
4. **Roll the hub and sandbox pods** so they watch/patch the new group.

The chart's `<prefix>-agentrunner-envoyegress-decision-point` Role/RoleBinding
names are unchanged (historical k8s-agents resource names) — only their
`apiGroups` entry moved.

### Pre-#415 dynamic-grants upgrade note (issue #422)

Installs that already ran `sandbox.egress.backend: envoy` with the dynamic
two-sidecar model (the pre-#415 default) and `approvals: patch` do **not**
fail the upgrade: the chart renders cleanly in the new static mode
(`dynamicGrants.enabled: false` is the default) — the decision-point
RBAC/ServiceAccount disappear, `NetworkPolicy/sandbox-isolation` drops the
Kubernetes-API/proctor rules, and hub-side `EgressGrant` CR patches keep
succeeding while no decision-point watches them, so approvals *appear* to
work but nothing enforces them. To preserve decision-point/proctor
enforcement, **set `sandbox.egress.dynamicGrants.enabled: true`** (and keep
the `EgressGrant` CRD + central proctor deployed) *before* upgrading.

### `approvals: rpc` render-fail combination

`approvals: rpc` is the one combination that **fails the render** instead of
downgrading: it needs the proctor channel, so the chart errors when
`sandbox.egress.approvals: rpc` is set while `dynamicGrants.enabled` is false.
Rollout checklist before flipping (issue #390):

1. **CA distribution:** add the hub's namespace (default `session-system`) to
   the proctor install's `TLS_DISTRIBUTION_NAMESPACES` so
   `ConfigMap/proctor-ca` is distributed there too — the hub mounts it at
   `/etc/proctor-ca/ca.crt` (`--k8s-egress-proctor-ca-file`).
2. **Reachability:** confirm the hub pod can reach the proctor on `:8443`
   (TLS gRPC, `--auth-mode=required`); the hub mounts a projected
   ServiceAccount token (audience `sandbox.egress.proctorTokenAudience`, 1h
   expiry) at `/var/run/secrets/agentrunner/proctor-token/token`
   (`--k8s-egress-proctor-token-file`).
3. **RBAC:** in `rpc` mode the chart adds the `approve`/`deny` custom verbs
   to the per-namespace `-egress-grants` Role (the proctor's per-RPC
   SubjectAccessReview checks them). Alternative: bind upstream's unbound
   `agentrunner-envoyegress-approver` ClusterRole to the hub SA as a
   cluster-level manual step — the chart picks the namespace-scoped verbs by
   default, so no manual binding is needed.
4. **Flip + rollback:** `--set sandbox.egress.approvals=rpc` redeploys the
   hub; rollback is setting it back to `patch` (or unset) — the patch path
   keeps deciding grants unchanged, and `approvals=patch` renders no
   RPC-mode volumes/args/verbs at all.

### `proctor-ca` / `proctor-token` startup requirements

decision-point v0.8.0+ **fails at startup** without the `--proctor-ca` /
`--proctor-token` pair:

- `--proctor-ca=/etc/envoyegress/proctor-ca/ca.crt` — read-only mount of the
  `ca.crt` key from `sandbox.egress.proctorCAConfigMap` (default `proctor-ca`).
  The proctor install must distribute that ConfigMap into `sandboxNamespace`
  **before** sandbox pods roll.
- `--proctor-token=/var/run/secrets/agentrunner/proctor-token/token` —
  projected token, audience `sandbox.egress.proctorTokenAudience` (default
  `agentrunner-egress-proctor`), 1h expiry.

Both are mounted **only** into the `decision-point` container, never into
`envoy`, `github-auth`, or the agent container. A stale plaintext caller
fails the TLS handshake and degrades to fail-closed denials — if escalations
suddenly deny everything, check that the proctor is serving TLS on `:8443`
with `--auth-mode=required` and that the CA matches.

## scripts/ admin tools

All scripts under `scripts/` are operator tools run from a workstation with
`gcloud` / `kubectl` / `jq` credentials; none are wired into CI except the
test harness.

### `scripts/check-mcp.sh` — smoke-test the read-only MCP endpoint

Reads the repo-scoped MCP token from Secret
`session-history-mcp-interactive-coding-kubernetes` (key `token`, namespace
`actions-runners`), then issues three JSON-RPC calls against `POST /mcp` on
`http://127.0.0.1:8787` (i.e. a live `just ui` port-forward or a local
`just dev` hub):

1. `tools/list` — should print all 4 read-only tool names.
2. `tools/call list_sessions` for `repo=wrossmorrow/interactive-coding-kubernetes`,
   `limit=3` — should return the 3 most recent sessions.
3. `list_sessions` for a **different** repo — should return
   `isError: true` ("access denied for repo: …"), proving repo scoping.

Expects the Secret to exist and the token to be non-empty (it exits 1 on an
empty token).

### `scripts/fix-session.sh` — rewrite a session's repo field

```
scripts/fix-session.sh <bucket> <owner/name> <session_id>
```

Downloads `gs://<bucket>/sessions/<session_id>/metadata.json`, rewrites
`.repo` to the target repo, shows the diff, requires typing `ok` to confirm,
then re-uploads with `--content-type=application/json` and runs
`kubectl -n session-system rollout restart deploy/session-hub` so the hub
re-reads the corrected metadata. Requires `gcloud` auth to the archive
bucket; strict-mode — a failed download aborts before any upload.

### `scripts/rm-session.sh` — back up and delete a session

```
scripts/rm-session.sh [--yes|-y] <bucket> <session_id>
```

Recursively backs up `gs://<bucket>/sessions/<session_id>/` into
`./backup/sessions/` first, requires typing `yes` to proceed (skipped with
`--yes` / `-y`), then runs `gcloud storage rm -r` on the session prefix.
The backup is local-only — copy it off the workstation if it matters.

### `scripts/test-scripts.sh` — behavioral test harness

```bash
bash scripts/test-scripts.sh   # or: just test-scripts
```

Runs the operator scripts against stubbed `gcloud` / `kubectl` / `curl`
binaries (no real cloud operations) and asserts the guard rails: missing-arg
refusal, strict-mode abort before upload, the confirmation prompts, the
`--yes` bypass, and the check-mcp call sequence. `just check` runs this via
the `test-scripts` recipe.

## Troubleshooting

### Egress `403 EGRESS_HOST_NOT_ALLOWED`

The sandbox envoy sidecar rejected a CONNECT/request for a host outside the
allowlist. The ratified static-bootstrap denial is a direct `403` with the
`EGRESS_HOST_NOT_ALLOWED` reason (plus `x-agentrunner-egress-*` denial
headers on proxied requests). Diagnosis order:

1. **Is the host supposed to be allowlisted?** Allowlist entries must be
   glob-form: legacy Squid-style leading-dot entries (`.github.com`) are
   rejected by the hub with a "use `*.example.com`" error. Check the rendered
   `<prefix>-sandbox-envoy-bootstrap` ConfigMap in `sandboxNamespace`.
2. **Dynamic-grants mode:** the host should have escalated into a pending
   `EgressGrant` CR (`agentrunner.wrossmorrow.org/v1alpha1`) in
   `sandboxNamespace`. Approve it via the hub UI (or the proctor rpc path if
   `approvals: rpc`). If grants never appear, check the decision-point
   sidecar logs and the CRD's presence (see the v0.8.0 runbook above —
   installs scoped to the old group fail closed).
3. **`403` + `squid` / `proxy` strings** in agent output are what the hub's
   egress detector keys on to record escalations (`pkg/hub/egressdetect`),
   so a denial that produces neither the structured body nor a `403` status
   can hide the escalation entirely.

### `kubernetesApiCidrs` and the RFC1918 rule

Dynamic-grants mode needs the decision-point sidecar to reach the Kubernetes
API to watch `EgressGrant`s. `NetworkPolicy/sandbox-isolation` only admits
the cluster API when `sandbox.egress.kubernetesApiCidrs` lists its `/32`
CIDR(s):

- Get them with `kubectl get endpoints kubernetes`.
- **Rule:** if the API endpoint is a private/RFC1918 address, you must set
  the CIDR explicitly. When the value is empty the policy renders the
  unroutable `192.0.2.1/32` placeholder, so RFC1918 API endpoints remain
  blocked (fail-closed) — decision-point watches go stale and grants are
  never enforced. Public-IP API endpoints (e.g. default GKE Autopilot
  control planes) already match the external TCP 443 rule.
- The knob is inert (and a render-time WARNING) when
  `dynamicGrants.enabled: false`.

### Per-session token Secret key shapes

The per-session Kubernetes Secret carries three bearers used by the envoy
credential proxy (EGR-14a, issues #406 / #407) and the hub's token manager:

| Key | Consumer |
| --- | --- |
| `token` | session-sink ingest (`POST /internal/sessions/{id}/*` uploads from pi-sessiond). |
| `rpc-token` | daemon RPC — `PI_SESSIOND_TOKEN` references it, since the upload token no longer rides the agent env. The hub resolves it via `TokenManager`'s RPC lookup (`pkg/hub/tokens.go`: `SetRPCLookup` / durable-source resolution). |
| `analyst-token` | analyst hop (`SESSION_ANALYST_URL` → `/analyst` route; analyst-mode sessions only). |

If daemon RPC auth fails after a hub upgrade, check that the hub's RPC lookup
is wired (durable Secrets source on the `rpc-token` key) — the legacy
fallback to `SESSION_HUB_TOKEN` only applies to LocalSpawner and pre-EGR-14a
sessions, and hub-side cache entries are freshness-bounded, so a replica that
misses a rejoin re-resolves within one TTL window rather than serving a
stale bearer forever.

### Postgres / HA knobs (and the `TEST_DATABASE_URL` gate)

- `postgres.enabled: true` switches session metadata to Postgres
  (JSONB + indexed projection columns, one-time backfill; terminal
  `metadata.json` mirrored to the object store fail-open) and enables the
  Postgres event log with cross-replica SSE fan-out (LISTEN/NOTIFY).
- Connection: `postgres.existingSecret` (key `uri`) wins over
  `postgres.url`; enabling neither fails at render time. The URL is injected
  as `DATABASE_URL`.
- **Supported HA configuration:** `hub.replicas > 1` must be paired with
  `postgres.enabled: true` and `hub.tokenSigningKey.existingSecret` (stateless
  per-session token verification across replicas). `hub.startupProbe` (on by
  default) holds liveness/readiness until cold-start migrations/backfill
  finish. Board polling is pinned to a single leader replica via a Postgres
  advisory lock — no per-replica duplicate polling.
- The Postgres-backed code paths (`pkg/hub/state`, `pkg/hub/events`) have
  integration tests gated on the `TEST_DATABASE_URL` environment variable;
  `just check` (and CI) never sets it, so they skip. To exercise them
  manually:

  ```bash
  TEST_DATABASE_URL=postgres://user:pass@host/db \
    go test -race -v ./pkg/hub/state/ ./pkg/hub/events/
  ```