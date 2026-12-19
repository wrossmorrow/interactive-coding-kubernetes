# Security

This is the canonical security reference for
[interactive-coding-kubernetes](https://github.com/wrossmorrow/interactive-coding-kubernetes):
the consolidated threat model, the Egress control (`EGR-*`) posture actually
implemented in this repo, and the pod-hardening baseline. The site landing
page and the tutorials link here; every item below is verified in-tree. Code
anchors use `path:line` (line numbers may drift — grep for the symbol).

Every EGR ID cited here exists in this repo's code or issue history: **00,
01, 02, 03, 13b, 14a, 15b**, plus **14b** named only as future work. Spot-check
with `grep -rn "EGR-" pkg/`.

## Threat model

The unit of untrusted execution is the **sandbox pod**: a per-session pod in
the sandbox namespace (`sandboxNamespace`, default `interactive-sessions`)
rendered by `pkg/k8s` that runs `pi-sessiond` driving `pi --mode rpc`. Inside
the `agent` container, model-driven tool calls (shell commands, builds,
fetches) are effectively untrusted code — treat them as attacker-controlled,
including under prompt injection from cloned repos, issues, and PR content.

The primary threats are therefore:

- **Exfiltration.** The agent can read the cloned workspace, transcripts in
  flight, and anything else mounted into its container; uncontrolled egress
  would let it ship that data anywhere. Mitigations: allowlisted egress
  (EGR-00), SNI outer-tunnel gating (EGR-01), scoped DNS (EGR-02/03), and
  the NetworkPolicy that removes raw internet access except for gated or
  allowlisted paths.
- **Credential theft.** Control-plane bearers (gateway token, session-sink
  ingest token, analyst token, GitHub App material, cloud credentials) must
  never be readable by agent tool calls. Mitigations: the sandbox holds **no
  cloud credentials at all** — the pod sets
  `AutomountServiceAccountToken: false` and the sandbox namespace has no GCS
  IAM; bearers that sandboxes need to *reach services through* ride the
  in-pod credential proxy, never the agent env (EGR-14a); and both spawners
  scrub the remaining credential env (`pkg/piconfig` `ScrubEnv`,
  `hub.LocalSpawner`).

Two structural facts shape the model:

- **The hub owns the archive.** The daemon never writes the session store
  directly; it uploads objects (`metadata.json`, parts, `workspace.bundle`,
  metrics) to `/internal/sessions/{id}/*` and `session-hub` is the sole
  writer (GCS or DirStore). Sandboxes can neither read nor rewrite the
  archive store.
- **Egress is enforced in-pod, not on a shared hop.** The Envoy sidecar
  enforces the allowlist (and optionally the credential proxy and gate
  tunnel) inside every sandbox pod, so a compromised pod cannot route around
  it via a shared proxy.

## Multi-user authorization model

The hub's authorization story has two modes; both live in `pkg/hub` (`authz.go`,
`authz_http.go`) and are wired in `cmd/session-hub` behind
`--auth-repo-scope` / `--auth-admin-users` / `--auth-repo-cache-ttl` /
`--slack-user-map` (chart values `auth.repoScope`, `auth.adminUsers`,
`auth.repoCacheTTL`, `notify.slack.userMap`).

- **Default: `AllowAllAuthorizer` — single-trust-boundary deployments are
  unchanged.** Unless `auth.repoScope=true`, the hub uses the built-in
  `AllowAllAuthorizer`: every authenticated (or, with `auth.mode=none`, any)
  caller has full access, and the hub makes **zero** GitHub permission calls.
  Hubs that run behind one gateway token / one trusted proxy keep today's
  behavior exactly.
- **Opt-in per-repo scoping is fail-closed.** With `auth.repoScope=true` (and
  therefore `auth.mode=proxy-headers` — the chart and the Go binary both
  refuse the combination with `mode=none`, and the chart also refuses it
  without `wakeup.githubAppSecretName`, which is how the chart wires the
  GitHub App installation-token provider the hub requires to boot), every browser-facing `/api` + SSE
  read/write is gated on the caller's actual GitHub permission (read/write) on
  the session's repo; cluster-wide surfaces (`GET /api/k8s-events`,
  `GET /api/egress-grants`) become `auth.adminUsers`-only. Any doubt resolves
  to **deny**: a missing/absent identity, an unmapped Slack member ID, a
  malformed repo string, and GitHub 404 (no repo access / not a collaborator),
  403 (App lacks permission), 5xx, network or token errors all deny — an
  upstream error is never read as a grant. Invisible sessions answer 404 (not
  403) so existence is not leaked. `auth.adminUsers` is the escape hatch for
  repo-less sessions (they have no repo to scope) and the admin-only surfaces;
  while repo scope is enforced, those logins also resolve every repo-scoped
  permission check **unconditionally** to admin — on every repo, at all times,
  on both the hub API and the Slack listener — treating them as fully trusted
  principals (and keeping them online during GitHub rate-limit windows).
- **No user OAuth tokens exist.** Enforcement resolves permissions with the
  hub's existing GitHub App **installation-token** mechanism (the same
  token-minting path the board fetcher and wake watcher use). No user OAuth
  token is stored, forwarded, or in the pod spec anywhere.
- **Created-by is hub-owned metadata.** A session's `Author` stamp is written
  by the hub from the authenticated caller (`mergeHubMetadata` treats it as
  hub-owned) and is the basis for the repo-less read/write rule (only the
  Author or an admin may touch repo-less sessions); a daemon flush cannot
  rewrite it.
- **Slack identity requires an explicit map.** The inbound command listener
  resolves Slack member IDs to GitHub logins only via `notify.slack.userMap`
  (`SLACK_USER_MAP`, `slackMemberId:githubLogin` pairs); an unmapped member is
  denied, never guessed. Member IDs and GitHub logins are not secrets. With
  `auth.repoScope=true` the Helm chart additionally **fails the render** when
  the Socket Mode listener (`notify.slack.appTokenSecret`) is configured
  without `notify.slack.userMap` — otherwise the listener would render cleanly
  yet deny every command at runtime.
- **Slack-side repo-scope enforcement covers both topologies.** Per-user
  repo-scope checks on inbound Slack commands run wherever the Socket Mode
  listener shares the process with the Authorizer: the single-process
  (`--role=all`) deployment **and** the opt-in split topology
  (`hub.ingestor.enabled=true`), whose ingestor carries the same
  `SESSION_AUTH_REPO_SCOPE` / `SESSION_AUTH_REPO_CACHE_TTL` wiring from
  `auth.repoScope` / `auth.repoCacheTTL` (issue #627). The Go binary exempts
  `--role=ingestor` from the `--auth-mode=proxy-headers` precondition because
  the ingestor serves no browser traffic — its repo-scope identities come
  from `notify.slack.userMap` (`SLACK_USER_MAP`), not proxy headers — while
  the fail-closed deny semantics and the `userMap` render guard (a Socket
  Mode listener without a map fails the render when repo scope is on) are
  unchanged.
- **What is *not* covered by per-user authz.** `/mcp` remains a service-token
  endpoint (machine callers, outside browser identity) and is not gated by
  repo scope; internal and CI bearers — `SESSION_SINK_TOKEN`, the deployment
  ingest token, the ingestor→web dispatch token — authenticate services, not
  users, and are unaffected.
- **Required GitHub App permission: `Members: read`.** The
  collaborator-permission check
  (`GET /repos/{owner}/{repo}/collaborators/{user}/permission`) answers 200
  only when the App holds `Members: read`; a misconfigured App gets 403s, and
  403 resolves to deny (fail closed deny-all), so a permission misconfiguration
  locks users out rather than silently widening access.

## Container trust boundaries

A sandbox pod runs up to three containers (`pkg/k8s/render.go`):

| Container | Role | Credential exposure |
| --- | --- | --- |
| `agent` | `pi-sessiond` + `pi` (the untrusted code) | No cloud credentials, no gateway/hub bearers on the `envoy` backend (EGR-14a drops them); `PI_SESSIOND_TOKEN` accepted residual (below) |
| `github-auth` | Init-sidecar minting the authoring GitHub App token; interactive sessions only | App PEM read-only at `/run/secrets/gh-app`, minted token on the `gh-token` volume; never on the agent env in broker mode (EGR-15b) |
| `envoy` | Allowlist enforcement, optional credential proxy (loopback `127.0.0.1:10001`), optional gate tunnel | `egress-creds` volume (SDS docs + Secret keys) mounted read-only **in envoy only** |

In the opt-in dynamic-grants model a fourth container, `decision-point`,
joins (upstream `cmd/decision-point`); its proctor CA + projected token are
mounted into **that container only**, never into `envoy`, `github-auth`, or
`agent`.

### NetworkPolicy: `sandbox-isolation`

`NetworkPolicy/sandbox-isolation` (name constant
`NetworkPolicyName`, `pkg/k8s/render.go:80`, built by `BuildSandboxNetworkPolicy`)
selects `app.kubernetes.io/component: sandbox` pods:

- **Ingress:** only from the `session-hub` pod (`app.kubernetes.io/name:
  session-hub`) in the hub namespace — no other pod can dial the daemon RPC
  port (`8787`-class ports aside).
- **Egress:**
  - **Scoped DNS** (EGR-02): `egresswire.ScopedDNSRule` — kube-dns /
    node-local-dns pods plus the GKE NodeLocal DNSCache link-local address,
    plus any `gateDNSServers` pinned as `/32`s. Raw `:53` sockets must not
    reach external attacker-controlled nameservers (exfil/C2 channel).
  - **AI gateway namespace** on tcp/8080 (namespace-label-matched).
  - **The session-hub pod** on the hub listener port derived from `--hub-url`
    (works in split-listener mode).
  - **External tcp/443** excluding `169.254.169.254/32` (cloud metadata /
    Workload Identity endpoint) and the RFC1918 ranges `10.0.0.0/8`,
    `172.16.0.0/12`, `192.168.0.0/16` (no cluster/pod lateral traffic).
  - With **EGR-01 gating enabled**, the internet-wide 443 rule is *replaced*
    (not joined) by the egress-gate rule — no `0.0.0.0/0` remains anywhere in
    the pod policy (`egresswire.EgressGateRule`).
  - In the dynamic-grants model only, the policy additionally admits the
    Kubernetes API CIDRs (`sandbox.egress.kubernetesApiCidrs`; empty renders
    the unroutable `192.0.2.1/32` placeholder) and the proctor address.

## Egress posture (EGR controls)

The ratified `EGR-*` IDs that exist in this repo:

| EGR ID | Mechanism | Code anchor | Issue |
| --- | --- | --- | --- |
| **EGR-00** | Static Envoy allowlist (default mode): `egresswire.RenderStaticBootstrap` renders one virtual host per allowlisted domain, SNI-checked CONNECT tunnels, and the `403 EGRESS_HOST_NOT_ALLOWED` direct response for everything else. Single envoy sidecar; Squid retired (`EgressBackendEnvoy` is the only backend). | `pkg/k8s/render.go` (`EgressBackendEnvoy`, static-bootstrap render), `egresswire` v0.8.0 | #415 |
| **EGR-01** | **egress-gate** SNI outer tunneling: with `sandbox.egress.gate*` set, SNI-validated CONNECT tunnels hop through the in-pod Envoy to the cluster egress-gate Service (mTLS + projected gate token) instead of dialing upstream; the NetworkPolicy 443 rule is replaced by the gate rule. | `pkg/k8s/render.go` (`egressGateOptions`, gate knobs), `egresswire.EgressGateRule` | #394 |
| **EGR-02** | DNS scoping: the sandbox policy admits only cluster resolvers (kube-dns / node-local-dns / NodeLocal DNSCache link-local + pinned gate DNS `/32`s) on `:53`. | `pkg/k8s/render.go` (EGR-02 comment, `egresswire.ScopedDNSRule`) | — |
| **EGR-03** | Resolver pinning: with gating on, `dnsPolicy: None` + `dnsConfig` pinning the operator-supplied `gateDNSServers` IPv4 literals (never falls back to the node resolver; `Validate` requires a non-empty list). | `pkg/k8s/render.go` (EGR-03 block), `egresswire.EgressGateDNSLockdown` | — |
| **EGR-13b** | Git hardening: every hardened git subprocess gets neutralizing `-c` flags (`core.hooksPath=/dev/null`, `core.fsmonitor=false`, `protocol.ext.allow=never`, `diff.external=`, …) so a prompt-injected agent cannot fire planted hooks/config code-execution vectors between observation and archive capture. | `pkg/workspace/gitexec.go:17` | — |
| **EGR-14a** | In-pod credential proxy: loopback `127.0.0.1:10001` `credential_proxy` listener; `/gateway`, `/session-sink`, `/analyst` routes inject per-endpoint `Authorization` headers from an `egress-creds` volume mounted in the **envoy container only**; `AGENT_GATEWAY_TOKEN` / `SESSION_HUB_TOKEN` / `SESSION_ANALYST_TOKEN` are dropped from the agent env. | `pkg/k8s/credentialproxy.go`, `pkg/k8s/render.go` | #406 / #407 |
| **EGR-14b** | *(Future work — not implemented.)* Tokenless full close: `PI_SESSIOND_TOKEN` stays readable via `/proc/1/environ`; closing that fully is EGR-14b territory. | `pkg/piconfig/env.go:32–37` (named as future work) | — |
| **EGR-15b** | Policy-gated in-pod `gh-broker`: the agent's `gh` CLI talks to a broker on `127.0.0.1:8585` inside the `github-auth` sidecar (`DefaultGitHubBrokerAddr`), so the agent never holds the GitHub App key or a raw token; the broker enforces repo policy per command. | `pkg/k8s/render.go:44–47` | #436 |

Adjacent, non-EGR control: the opt-in **ALS egress-sink** streams Envoy
access logs (egress audit trail) to an AccessLogService receiver
(`EgressSinkAddress` / `EgressSinkNamespace`, issue #447,
`pkg/k8s/egresssink.go`). It is fail-open pure telemetry: sink health never
blocks sandbox egress, and no volumes, secrets, or CRDs are involved.

### Denied host → grant lifecycle (dynamic-grants mode)

Only the two-sidecar dynamic-grants model has the escalation lifecycle; in
static Envoy mode (EGR-00) a non-allowlisted host is a hard `403
EGRESS_HOST_NOT_ALLOWED` with no grant path:

1. The agent dials a host that is not allowlisted and not covered by a grant.
2. The denial is recorded as a pending `EgressGrant` CR in the sandbox
   namespace (`spec.state=pending`, empty `spec.approvedBy`) — the grant is
   **never enforced while pending**.
3. A human approves or denies via the UI (which calls the hub's egress-grant
   endpoints; in `approvals: rpc` mode that routes through the central
   proctor's `EgressService` instead of patching the CR).
4. Approving flips `spec.state` and the decision-point picks the grant up on
   its watch; approving/denying again is refused with 409 (terminal states are
   exited only by delete — upstream CEL state machine).
5. Deleting the grant removes the exception; the host is denied again.

The hub is never the grant writer — it decodes the CRs as unstructured and
provides only the read/approve surface, so a compromised hub cannot mint an
enforced grant on its own (the CRD + upstream CEL validation own the lifecycle).

### Egress allowlist defaults (EGR-00)

The static bootstrap covers GitHub and package registries (defaults include
`github.com`, `*.github.com`, `*.githubusercontent.com`, …). Because sandboxes
hold no cloud credentials, `storage.googleapis.com` on the allowlist is safe
for public reads only — private GCS remains unreachable. Legacy leading-dot
entries (`.github.com`) are rejected by the hub ("use `*.example.com`").

### Credential proxy detail (EGR-14a)

- The per-session token Secret carries `token` (session-sink ingest),
  `rpc-token` (daemon RPC — the agent only sees `PI_SESSIOND_TOKEN`
  referencing it, and the hub resolves it via
  `PodSpawner.LookupRPCToken`), and `analyst-token` (analyst hop).
- Each endpoint's Secret key and its `sds-<slug>.yaml` SDS document project
  together into the read-only `egress-creds` volume in `envoy` only; the
  injector pins `trusted_ca` and SNI for `https://` targets.
- Fail-closed guards (`pkg/k8s/credentialproxy.go`,
  `Validate()` / `Spawn()`): with EGR-01 gating enabled, the gateway target
  must be loopback or a service in the gateway namespace on tcp/8080, and
  hub-side endpoints must be loopback or cluster-service DNS — gated egress
  carries only raw CONNECT tunnels and cannot carry per-request
  `Authorization` injection, so anything else fails at render/spawn time
  rather than silently dropping credentials.
- With no endpoint configured, injection is a strict no-op (byte-identical
  bootstrap, legacy env behavior).
- Issue #683 exception — the planner's derived MCP bearer
  (`SESSION_HUB_MCP_TOKEN` / `SESSION_HUB_MCP_URL`) dials the hub's own URL
  directly: `/mcp` is not a proxied credential endpoint, so the hub host
  stays in `NO_PROXY` whenever a bearer is issued (the sandbox NetworkPolicy
  already permits direct pod→hub egress on the hub port). Derived MCP tokens
  are stateless and unrevocable, so the hub's derived-auth path also gates on
  session status: a closed session's bearer stops authenticating. A planner
  session's `Repo` is additionally hub-owned in `mergeHubMetadata` even with
  `--auth-repo-scope=false` (retargeting goes through
  `POST /api/sessions/{id}/settings`), so a daemon flush cannot rewrite
  `meta.Repo` — the repo the rejoin path mints the bearer's scope from.

### Env scrubbing

`ScrubEnv` (`pkg/piconfig`) removes hub tokens, gateway tokens, and cloud
credential env (`SESSION_HUB_TOKEN`, `SESSION_SINK_TOKEN`,
`SESSION_ANALYST_TOKEN`, `MCP_TOKENS_FILE`, `SESSION_HUB_MCP_TOKENS`,
`SESSION_HUB_MCP_TOKEN`, `AGENT_GATEWAY_TOKEN`, `GITHUB_TOKEN` / `GH_TOKEN`,
`GITHUB_APP_*`, `PI_SESSIOND_TOKEN`, `GOOGLE_APPLICATION_CREDENTIALS`, plus
`AWS_`,
`WEB_AWS_`, `GCP_`, `CLOUDSDK_`, `INFISICAL_` prefixes) so tool calls executed
by `pi` cannot read them. Re-injection exception: `pi-sessiond`
(`cmd/pi-sessiond`) explicitly re-adds `SESSION_HUB_MCP_TOKEN` (planner) and
`SESSION_ANALYST_TOKEN` (analyst in local/dev, where no credential proxy
injects the bearer) via `ScrubEnv`'s extra-env map so `pi`'s MCP client can
expand the `${SESSION_HUB_MCP_TOKEN}` reference in the `mcp.json`
`Authorization` header at config level — the bearer is never written to disk
(`pkg/piconfig` `writeMCPConfig`). Accepted residual: `PI_SESSIOND_TOKEN` remains
readable via `/proc/1/environ` but only grants control of the agent's own
daemon — full closure is EGR-14b future work (`pkg/piconfig/env.go:32–37`).

## Parity with github-agent-runner

This repo consumes the upstream
[`wrossmorrow/github-agent-runner`](https://github.com/wrossmorrow/github-agent-runner)
egress stack and keeps its wire shapes byte-compatible:

- **`EgressGrant` CRD** — `agentrunner.wrossmorrow.org/v1alpha1`, resource
  `egressgrants` (`pkg/hub/egressgrants.go`, group/version/resource
  constants). The hub decodes grants as unstructured and **never writes the
  grant lifecycle**: a denied sandbox host records a pending
  `EgressGrant` (`spec.state=pending`, empty `spec.approvedBy`, never
  enforced); the hub provides the read/approve surface only. Terminal
  approved/denied states are exited only by delete (upstream CEL state
  machine), so the hub refuses re-decisions with 409.
- **UI approvals** — the UI's egress-approval panel drives the hub's grant
  endpoints; when the CRD is absent (static Envoy mode) the handler
  soft-disables the surface (200 with `enabled=false`) instead of erroring.
- **Decision-point / proctor split** (`sandbox.egress.approvals`,
  `patch | rpc`, issue #390): `patch` (default) decides escalations by
  JSON-patching the CR itself; `rpc` routes approve/deny through the central
  proctor's `EgressService`. `approvals: rpc` fails chart render when dynamic
  grants are off rather than silently downgrading.
- **TLS + TokenReview proctor channel** — decision-point v0.8.0+ requires
  `--proctor-ca` + `--proctor-token` (projected token, audience
  `agentrunner-egress-proctor`, 1h expiry) and fails closed at startup
  without them; the proctor serves TLS gRPC on `:8443` with
  `--auth-mode=required` (TokenReview). The decision-point sidecar talks
  ext_proc over a pod-private Unix domain socket (no TCP port).
- **`proctor-ca` distribution requirement** — the proctor install must
  distribute `ConfigMap/proctor-ca` (`ca.crt`) into the sandbox namespace
  **before** sandbox pods roll; a stale plaintext caller fails the TLS
  handshake and degrades to fail-closed denials. In `rpc` mode the hub's
  namespace joins `TLS_DISTRIBUTION_NAMESPACES` (mounted at
  `/etc/proctor-ca/ca.crt`).

## Pod hardening

- **PSS "restricted" SecurityContexts** (issue #432,
  `pkg/k8s/render.go` pod/agent security contexts): `runAsNonRoot: true` with
  a **numeric** `runAsUser: 1000` (kubelet-verifiable — a non-numeric image
  `USER node` would otherwise fail the check), `fsGroup: 1000`,
  `RuntimeDefault` seccomp, `enableServiceLinks: false`,
  `AllowPrivilegeEscalation: false` + `capabilities.drop: [ALL]` on every
  container. `github-auth` adds `readOnlyRootFilesystem: true` (it never
  writes to its rootfs). The `agent` container is deliberately **not**
  read-only-rootfs yet (toolchain images need a writable rootfs until `/tmp`
  and `$HOME` become emptyDirs — tracked as future work). envoy /
  decision-point override with their sidecar UIDs
  (`egresswire.EnvoySidecarUID` / `DecisionPointSidecarUID`).
- **No Kubernetes API credentials for the agent** —
  `AutomountServiceAccountToken: false` pod-wide; in static Envoy mode the pod
  carries no ServiceAccount at all.
- **`activeDeadlineSeconds` backstop** (issue #434,
  `DefaultActiveDeadlineSeconds = 36000` — `pkg/k8s/render.go:48–51`): when
  `pi-sessiond`'s in-process idle pause cannot fire, the kubelet still
  terminates the pod after 10h; with `RestartPolicy: Never` the pod ends
  `Failed` (reason `DeadlineExceeded`) and the hub surfaces the session as
  failed/closed instead of Running forever. Operators pass 0 to opt out.
- **Fail-closed renders** — partial gate configuration (any `gate*` knob
  without `gateAddress`) fails hub startup instead of silently dropping the
  gate; retired egress backends (`squid`) fail with a migration error; the
  credential-proxy gateway/hub endpoint guards (EGR-14a) fail at
  `Validate()` / `Spawn()`.

## LocalSpawner parity note

`hub.LocalSpawner` (child processes; used by `just dev` and the local E2E)
scrubs the same credential set from child subprocesses that the K8s path
keeps out of the agent container, so local dev matches production isolation:
`SESSION_HUB_TOKEN`, `SESSION_SINK_TOKEN`, `SESSION_ANALYST_TOKEN`,
`MCP_TOKENS_FILE`, `SESSION_HUB_MCP_TOKENS`, `SESSION_HUB_MCP_TOKEN`,
`AGENT_GATEWAY_TOKEN`, `GITHUB_TOKEN` / `GH_TOKEN`, `GITHUB_APP_*`,
`PI_SESSIOND_TOKEN`, `GOOGLE_APPLICATION_CREDENTIALS`, plus `AWS_`, `WEB_AWS_`, `GCP_`,
`CLOUDSDK_`, `INFISICAL_` prefixes (`pkg/hub/spawner.go`, scrub via
`pkg/piconfig` `ScrubEnv`). Local dev has no Envoy/gate/network enforcement —
the scrubbing and git hardening are the parity guarantees that carry over.

## Known residual risks

- `filter.<driver>.clean/.smudge` (paired with a planted `.gitattributes`)
  can still fire on checkout/status; git has no global `-c` flag to disable
  arbitrary filter entries and the agent shares UID 1000 (accepted, documented
  in `pkg/workspace/gitexec.go`; the `--no-ext-diff`/`--no-textconv` splice
  covers the `diff.<driver>.textconv` subset only).
- `PI_SESSIOND_TOKEN` is readable via `/proc/1/environ` (EGR-14b future
  work); it grants only control of the agent's own daemon.
- The `agent` container rootfs is writable until `/tmp`/`$HOME` move to
  emptyDirs (tracked above under pod hardening).
- In static Envoy mode there is no escalation path: unknown hosts are simply
  denied. If your workload needs on-demand host access, run the
  dynamic-grants model (`sandbox.egress.dynamicGrants.enabled: true`) with the
  upstream CRD + proctor deployed.
- The hub itself is a high-value target (it owns the archive and can spawn /
  terminate sandboxes): keep it behind an authorized ingress or `just ui`
  port-forward, and use the hub's auth modes / NetworkPolicy rather than
  exposing it directly. See site tutorial 02 (HA + OAuth ingress,
  https://ick.wrossmorrow.org/tutorials/02-ha-and-oauth) and the `auth.*`
  row in [OPERATIONS.md](OPERATIONS.md).

## Verifying the posture

Quick audit checklist for an existing deployment:

- `kubectl -n <sandboxNamespace> get networkpolicy sandbox-isolation -o yaml`
  — external 443 must exclude `169.254.169.254/32` + RFC1918 (or be replaced
  entirely by the EGR-01 gate rule).
- `kubectl -n <sandboxNamespace> get pod <sandbox-pod> -o jsonpath
  '{.spec.automountServiceAccountToken}{" "}{.spec.securityContext}'` —
  token automount `false`, `runAsNonRoot: true`, numeric `runAsUser: 1000`.
- Envoy bootstrap ConfigMap (`<prefix>-sandbox-envoy-bootstrap`):
  `EGRESS_HOST_NOT_ALLOWED` direct-response present (EGR-00); with gating on,
  the gate cluster + `credential_injector` routes appear (EGR-01/14a).
- A sandbox's rendered env carries **no** `AGENT_GATEWAY_TOKEN` /
  `SESSION_HUB_TOKEN` / `SESSION_ANALYST_TOKEN` on the `envoy` backend
  (EGR-14a); `curl http://127.0.0.1:10001/...` from inside the pod reaches
  the credential proxy.
- A non-allowlisted `curl https://example.com` from a sandbox returns
  `403` with `EGRESS_HOST_NOT_ALLOWED` (EGR-00) or a gate denial (EGR-01).

Repo-side checks:

```bash
# every EGR ID cited here must appear in code:
grep -rn "EGR-" pkg/

# pod render hardening / gate / credential-proxy tests:
go test -race ./pkg/k8s/... ./pkg/workspace/... ./pkg/piconfig/...

# full repo gate:
just check
```

Deployment-side posture (gate CA distribution, `proctor-ca` distribution,
`gateDNSServers` pinning) is documented per-value in
[OPERATIONS.md](OPERATIONS.md) and the Helm chart values; the controls above
all fail closed when their prerequisites are missing.