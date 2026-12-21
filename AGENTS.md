# AGENTS.md — interactive-coding-kubernetes

Model-agnostic K8s workbench for `pi` coding sessions. `session-hub` (control
plane) + `pi-sessiond` (per-sandbox daemon) + embedded zero-build web UI +
Helm OCI chart. See README.md for full architecture.

## Layout

- `cmd/session-hub` — control-plane server (UI, /api, /internal, /mcp, SSE)
- `cmd/pi-sessiond` — per-sandbox headless daemon (runs `pi --mode rpc`)
- `cmd/k8s-agents` — zero-ingress dev CLI (`just ui` = kubectl port-forward)
- `pkg/hub` — hub server, routes, Spawner interface + LocalSpawner, ingest/
  merge, MCP, analyst, wake-up watcher, auth, tokens
- `pkg/k8s` — K8s PodSpawner + sandbox NetworkPolicy/pod rendering
- `pkg/sessiond` — daemon HTTP server (flush/close/pause, RPC proxy)
- `pkg/sessions` — metadata/types, stores (DirStore/GCS/HTTP), metrics, transcript
- `pkg/piconfig`, `pkg/pirpc`, `pkg/telemetry`, `pkg/workspace` — pi config,
  RPC protocol, resource sampler, workspace bundle
- `ui/` — zero-build SPA embedded via `ui/embed.go` (no bundler; edit
  `ui/static/*` directly)
- `charts/k8s-agents` — Helm OCI chart; `images/` — Dockerfiles;
  `agents/*.md` — per-mode sandbox prompts; `testdata/fake-pi.mjs` — E2E fake
- Go 1.26, Node 22 (UI tests only)

## Verification

- `just check` — fmt-check, vet, build, `go test -race -shuffle=on`, UI tests.
  This is what CI runs and attests (via `test-proof`) for exact SHAs.
- **Solve / fix agents:** run **targeted checks** for the packages/surfaces you
  touched (`just fmt-check && just vet`, `go test -race ./pkg/<pkg> -run ...`,
  `just test-ui`, `just test-site`). You do **not** need to run full `just check`
  unless your changes are cross-cutting — CI independently verifies and attests
  exact SHAs.
- **Review agents:** do **not** run full test suites. Check the test-proof
  prompt banner (and, when mounted, the read-only `test-proof` MCP tools
  `list_verified_claims` / `check_claim`) for attested and pending test runs on
  the PR's exact SHA.
- `just test-ui` — `node --test ui/app.test.mjs`
- **Do not run `npm install`, `npm ci`, `npx`, or `cd site && npm run build`**
  inside agent runners (`registry.npmjs.org` is intentionally blocked on agent
  runners; VitePress builds run in `.github/workflows/pages.yml` — verify
  `site/` locally with `node --test site/tutorials.test.mjs`, which
  `just check` already runs).
- `just dev` — local session-hub + LocalSpawner + pi-sessiond with fake-pi
- CI bot PRs cannot push `.github/workflows/**` or `CODEOWNERS`

## Invariants (do not regress)

- **Hub owns the archive.** The daemon never writes the session store
  directly; it uploads objects (`metadata.json`, parts, workspace.bundle,
  metrics) to `/internal/sessions/{id}/*` and the hub is the sole writer
  (GCS or DirStore). `pkg/hub/ingest.go mergeHubMetadata` is authoritative:
  hub-owned fields (PR linkage + auto/explicit flags, issue_number, wake
  policy, counters, ForkedFrom) survive daemon flushes — keep daemon-driven
  paused/closed transitions winning.
- **Spawner parity.** `hub.LocalSpawner` (child processes; used by the E2E in
  `pkg/hub/hub_test.go` and `just dev`) and `k8s.PodSpawner` implement the
  same `hub.Spawner` interface. Fix behavior once in the hub, not per-spawner;
  local E2E must stay green as the k8s-path proxy.
- **Sandboxes hold no cloud credentials** (no GCS IAM,
  `AutomountServiceAccountToken=false`, egress allowlist via Envoy sidecar).
  Do not add sandbox-side cloud access or new egress.
- **Authz-sensitive files are automerge-blocked** (`.github/automerge-policy.json`
  `blockedPaths`): `.github/**`, `charts/**`, `images/**`, `go.mod`, `go.sum`,
  `pkg/k8s/render.go`, `pkg/k8s/spawner.go`, `pkg/piconfig/env.go`,
  `pkg/hub/tokens.go`, `pkg/hub/mcp.go`, `pkg/hub/archive.go`,
  `pkg/hub/github_app.go`, `pkg/hub/spawner.go`. Prefer changes that avoid
  these; if a task requires them, flag it for human review — the PR cannot
  automerge.
- Keep the UI zero-build: no package.json/bundler; tests stay in
  `ui/app.test.mjs` run by `node --test`.

## Working style

- Small, single-concern diffs (automerge caps: 10 files / 500 lines).
- Every PR description: "How to verify" with the exact `just` command(s).
- This file complements `agents/base.md` (sandbox tooling behavior); do not
  duplicate it.
