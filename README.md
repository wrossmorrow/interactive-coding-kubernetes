# interactive coding agents in kubernetes

Model-agnostic Kubernetes interactive coding-session workbench for [`pi`](https://pi.dev/) (`pi --mode rpc`) — and the control-plane UI for an autonomous GitHub agent factory.

The repo ships a control-plane server (`session-hub`, `cmd/session-hub`), a per-sandbox headless daemon (`pi-sessiond`, `cmd/pi-sessiond`), a zero-ingress dev CLI (`cmd/k8s-agents`), a zero-build embedded web UI (`ui/`), and a Helm OCI chart (`charts/k8s-agents`) that deploys session-hub onto GKE Autopilot and spawns ephemeral per-session sandbox Pods. Sandboxes hold **no cloud credentials**; all egress flows through an allowlisted Envoy sidecar.

## Docs

The full picture lives in the reference docs and the site — this README is the front door:

- **Website**: [https://ick.wrossmorrow.org](https://ick.wrossmorrow.org)
  - Guides: [factory board & flow](https://ick.wrossmorrow.org/guide/factory-and-flow), [MCP & telemetry](https://ick.wrossmorrow.org/guide/mcp-and-telemetry)
  - Tutorials: [00 — local dev](https://ick.wrossmorrow.org/tutorials/00-local-dev) · [01 — first Kubernetes deploy](https://ick.wrossmorrow.org/tutorials/01-first-k8s-deploy) · [02 — HA + OAuth ingress](https://ick.wrossmorrow.org/tutorials/02-ha-and-oauth) · [03 — sandbox security & egress](https://ick.wrossmorrow.org/tutorials/03-sandbox-security) · [04 — factory workflow](https://ick.wrossmorrow.org/tutorials/04-factory-workflow)
- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — component reference, lifecycle state machine, spawner parity, pause-to-zero, HA, event surface.
- **[docs/SECURITY.md](docs/SECURITY.md)** — threat model, `sandbox-isolation` NetworkPolicy, the `EGR-*` egress controls, credential proxy, pod hardening.
- **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — Helm values reference, `sandbox.egress.*` detail, proctor/CRD upgrade runbooks, egress upgrade & migration matrices, troubleshooting.

## Core features

- **Lifecycle & pause-to-zero** — `active` / `needs-attention` / `paused` (sandbox pod deleted, `workspace.bundle` and JSONL offset preserved, `$0` on Autopilot) / `closed`, plus `POST /api/sessions/{id}/fork` with toolchain/size/provider/model overrides.
- **Resource metrics** — per-session CPU/memory/disk samples archived to `sessions/<id>/metrics.jsonl.gz` and rolled up into `resource_summary` (DuckDB-queryable; see the [telemetry guide](https://ick.wrossmorrow.org/guide/mcp-and-telemetry)).
- **PR review wake-up loop** — PR-linked sessions poll GitHub review state via conditional-ETag requests (zero inbound webhooks), with `wake_policy` and anti-ping-pong guardrails.
- **Read-only analyst mode** — zero-repo meta-sessions querying the archive over `/internal/analyst/*` with a separate bearer token.
- **Read-only MCP server** — repo-scoped `POST /mcp` (`list_sessions`, transcripts, patches, search, egress-grant status) for ephemeral agent-runner pods.
- **Web UI** — embedded zero-build SPA: live SSE inbox, streaming transcripts, slash commands, fork modal, CI-review links.
- **Factory board** — GitHub-backed board + causal-pipeline flow view for the autonomous agent factory (see the [guide](https://ick.wrossmorrow.org/guide/factory-and-flow)).
- **Slack-native factory workflow** — drive the factory from Slack over Socket Mode (no Ingress needed): `/plan`, `/audit`, `/solve`, `/fix`, `/create` slash commands, in-thread `!solve` / `!fix` / `!create` / `!submit [solve|queue]` / `!close` commands, emoji-reaction issue-draft submission on `/plan` threads, and an optional opt-in LLM ("Slackifier") that condenses planner replies into digests and routes natural-language submit intent (`--slack-app-token`, `--slack-llm-endpoint`, …). See [docs/OPERATIONS.md](docs/OPERATIONS.md) for the operator setup.
- **Multi-user RBAC** — `--auth-repo-scope` / `SESSION_AUTH_REPO_SCOPE` enforces per-user GitHub repository read/write permissions on the hub API and the Slack command listener (mapped via `--slack-user-map` / `SLACK_USER_MAP`), with admin escapes via `SESSION_AUTH_ADMIN_USERS`; missing permissions fail closed and the default (off) keeps zero GitHub permission calls.
- **Pluggable object stores** — session archives live in GCS, S3 (`--s3-bucket`, including S3-compatible endpoints such as MinIO), Azure Blob Storage (`--abs-container`), or a local DirStore (`--store-dir`).

## Local development

```bash
just check                          # fmt-check + vet + build + go test -race -shuffle=on ./... + UI/site/script tests
just dev                            # session-hub + LocalSpawner (testdata/fake-pi.mjs) at http://127.0.0.1:8787
node --test ui/app.test.mjs         # UI slash-command / Escape / Stop-button tests (node:test)
helm lint charts/k8s-agents         # chart lint (also runs in CI)
```

`just dev` builds `.dev/bin/{session-hub,pi-sessiond}` and runs the hub against a local dir store with the fake `pi` binary. In local mode the spawner scrubs hub/cloud/GitHub credentials from child processes so tool calls never inherit the control plane's credentials (matching the K8s isolation posture — [docs/SECURITY.md](docs/SECURITY.md)).

## Deploy on Kubernetes (Helm OCI)

```bash
helm upgrade --install k8s-agents oci://ghcr.io/wrossmorrow/charts/k8s-agents \
  --namespace session-system --create-namespace \
  --set gcs.bucket=<your-session-archive-bucket>
```

The chart installs the session-hub Deployment (`session-system`), ClusterIP Service, `interactive-sessions` RBAC, and the model-catalog ConfigMap. Besides the default GCS bucket, the hub supports S3 (`--s3-bucket`) and Azure Blob (`--abs-container`) session stores. An opt-in bundled oauth2-proxy (`oauth2Proxy.enabled`) can front the hub's public listener for GitHub-OAuth multi-user access (`auth.mode=proxy-headers`); it requires an existing credentials Secret and a user gate (`oauth2Proxy.githubOrg` or the unified `users:` list). The full values reference (`gcs`, `mcp`, `wakeup`, `modelCatalog`, `sandbox.*`, `auth`, `oauth2Proxy`, `networkPolicy`, HA/Postgres) is in [docs/OPERATIONS.md](docs/OPERATIONS.md), with per-value defaults commented in [charts/k8s-agents/values.yaml](charts/k8s-agents/values.yaml); production postures (OAuth-ready ingress, egress gate, dynamic grants) are in [tutorials 01–03](https://ick.wrossmorrow.org/tutorials/01-first-k8s-deploy).

## Accessing the UI (zero ingress)

```bash
just ui                    # kubectl port-forward svc/session-hub -> http://127.0.0.1:8787
just ui --open             # also open the browser (cmd/k8s-agents ui)
```

`just ui` port-forwards the hub Service with auto-reconnect and a health watchdog — no ingress, no LoadBalancer.

## Repository Layout

| Path | What it is |
| --- | --- |
| `cmd/session-hub` | Control-plane server (spawner, ingest, analyst API, MCP, wake-up watcher, SPA) |
| `cmd/pi-sessiond` | Headless per-sandbox daemon (supervises `pi --mode rpc`, uploads parts/bundles, pause/close) |
| `cmd/k8s-agents` | Developer CLI (`k8s-agents ui` zero-ingress tunnel) |
| `pkg/hub` | HTTP routes, session index, wake-up watcher, MCP server, ingest, tokens, spawner interface, state/event layers |
| `pkg/k8s` | GKE Autopilot pod renderer (sandbox containers, NetworkPolicy, token secrets) |
| `pkg/sessions` | Lifecycle state machine, store backends (DirStore / HTTP / GCS / S3 / Azure Blob), transcripts |
| `pkg/piconfig` / `pkg/pirpc` | Model catalog + env scrubbing / RPC client |
| `ui/` | Zero-build embedded SPA (sessions inbox, live streaming, fork modal) |
| `charts/k8s-agents` | Helm OCI chart (Deployment, Service, RBAC, ConfigMaps, Namespace) |
| `images/sandbox/Dockerfile` | Thin sandbox image layered on `agentrunner-<toolchain>` |
| `ext/session-attribution` | `pi` extension stamping session-id/name/kind/repo/PR headers |
| `agents/*.md` | System prompts for interactive, read-only analyst, and read-only planner sessions ([agents/planner.md](agents/planner.md)) |
| `docs/`, `site/` | Reference docs + VitePress site (ick.wrossmorrow.org) |

## More

- Issues & PRs: issues are tagged `ready-for-agent` and are handled by the auto-fix workflows in `.github/workflows/`.
- Helm chart is published to `oci://ghcr.io/wrossmorrow/charts/k8s-agents` by `.github/workflows/containers.yml`.