# Tutorial 02 — Production: HA + OAuth

This tutorial takes the [Tutorial 01](/tutorials/01-first-k8s-deploy) install
to a production posture: identity-aware auth, durable Postgres state with
multi-replica hubs, and the GitHub App webhook receiver.

## 1. Auth behind an identity-injecting gateway

The hub ships a fail-closed trusted-proxy identity contract.

**Prerequisite — strip client-supplied identity headers.** Before the hub sees
a request, the gateway must strip or override any **client-supplied** identity
headers — `X-Forwarded-User` / `X-Forwarded-Email` (or the names you configure
via `auth.userHeader` / `auth.emailHeader`) — and inject identity from its own
auth layer. **Never forward a client-supplied value verbatim:** if the gateway
passes `X-Forwarded-User` straight through, any client that can reach the
public listener can forge an identity and bypass both the `401` gate and the
`403` allowlist. This applies to every route on the public listener (UI,
`/api/*`, WebSocket/SSE), not just browser traffic.

With that in place, set `auth.mode: proxy-headers` and put the hub behind
**oauth2-proxy** (or any gateway that injects identity headers — Envoy OIDC,
IAP, etc.):

```yaml
auth:
  mode: proxy-headers
  userHeader: X-Forwarded-User      # default; falls back to emailHeader
  emailHeader: X-Forwarded-Email    # default
  allowedUsers:                     # optional allowlist (user or email, case-insensitive)
    - you@example.com
  logoutUrl: https://<oauth2-proxy-host>/oauth2/sign_out
```

Behavior:

- Every public UI, API, and SSE route requires the user header — missing/empty
  → `401`, not in `allowedUsers` → `403`.
- `GET /api/me` returns `{ "user", "email", "logoutUrl" }` (or
  `{ "authMode": "none" }` when disabled); the UI header shows the signed-in
  user with a sign-out link when `logoutUrl` is set.
- `/internal/*`, `/mcp`, and health endpoints are never gated — they keep
  their own bearer tokens.
- An unknown `auth.mode` is rejected at startup and fails closed.

### Repo-scope RBAC: per-user GitHub permissions

For multi-user hubs where users see different repos, turn on
`--auth-repo-scope` (env `SESSION_AUTH_REPO_SCOPE`). The hub then gates
the browser-facing `/api` + SSE surfaces on the caller's GitHub
permission (**read**/write) on the target repo, makes the cluster-wide
surfaces (`GET /api/k8s-events`, `GET /api/egress-grants`) admin-only,
and enforces the same permissions on the inbound Slack command listener
per `SLACK_USER_MAP` GitHub login.

Prerequisites, enforced at startup:

- `--auth-mode=proxy-headers` (or `--role=ingestor` in the split
  topology below, which serves no browser traffic and takes repo-scope
  identities from `--slack-user-map` instead).
- The GitHub App token provider, with **'Members: read'** permission for
  collaborator lookups. Missing permission **fails closed deny-all**.
- Default `false` is unchanged behavior with zero GitHub permission
  calls — enabling it adds them.

`SESSION_AUTH_ADMIN_USERS` (flag `--auth-admin-users`) lists
comma-separated GitHub logins that keep the admin escapes: read/write of
repo-less sessions they did not create, plus the admin-only surfaces
listed above. While repo scope is enforced, these logins also resolve
every repo-scoped permission check **unconditionally** to admin (every
repo, all the time, on the hub API and the Slack listener) without any
GitHub collaborator API call — they are fully trusted principals and stay
online during GitHub rate-limit windows. `SLACK_USER_MAP` (flag `--slack-user-map`, e.g.
`U0123ABC:alice,U0456DEF:bob`) maps Slack member IDs to GitHub logins —
required for repo-scope enforcement on the Slack listener and for
`@login` attribution on `/solve`/`/fix`; malformed entries fail startup.

### Split topology note

The `--role=ingestor` / `--role=web` split keeps one webhook-ingesting
tier and separates browser traffic onto web replicas (`--role=web`
reverse-proxies `POST /webhooks/github` to the ingestor via
`--ingestor-url`). Repo-scope RBAC applies on the web tier; the
ingestor tier is exempt from the proxy-headers prerequisite because it
serves no browser routes.

## 2. Durable archive + Postgres state, 2 hub replicas

```yaml
gcs:
  bucket: your-session-archive-bucket

postgres:
  enabled: true
  existingSecret: my-cluster-app   # secret with a `uri` key holding the Postgres URL

hub:
  replicas: 2
  tokenSigningKey:
    existingSecret: hub-token-signing
```

- `postgres.existingSecret` names an existing Secret whose **`uri`** key is
  injected as the connection URL — e.g. the CNPG `<cluster>-app` secret.
  (An inline `postgres.url` also works; prefer the Secret for anything
  non-dev.)
- With Postgres enabled it becomes the source of truth for session metadata
  and enables the durable event log with cross-replica SSE fan-out
  (LISTEN/NOTIFY) and `Last-Event-ID` replay.
- The supported HA shape is `hub.replicas > 1` + `postgres.enabled` +
  `hub.tokenSigningKey.existingSecret` (stateless per-session token
  verification across replicas).

## 3. GitHub App webhook receiver

For event-driven board/PR updates, enable the HMAC-verified webhook receiver
at `POST /webhooks/github`:

```yaml
githubWebhook:
  existingSecret: github-webhook   # Secret whose `secret` key holds the HMAC secret

sandbox:
  githubApp:
    enabled: true
    appId: "<app id>"
    installationId: "<installation id>"
```

- `githubWebhook.existingSecret` is injected as `GITHUB_WEBHOOK_SECRET`; when
  set, `POST /webhooks/github` is enabled (an empty secret keeps the route at
  404). Configure your GitHub App's webhook to point at that URL.
- `sandbox.githubApp` supplies the interactive GitHub App identity
  (`appId` / `installationId`, PEM key material via the chart's Secret/
  ConfigMap values) used for in-sandbox GitHub access — including the
  policy-gated in-pod `gh-broker` listener on `127.0.0.1:8585` (EGR-15b).

## Verify

```bash
kubectl -n session-system rollout status deploy/session-hub
kubectl get networkpolicy -n <sandbox-namespace>   # sandbox-isolation present
```

Open the UI through your oauth2-proxy-protected gateway: unauthenticated
requests to `/api/sessions` should return `401`, and a signed-in browser
should show your user in the header with the sign-out link.

For the full operator guide (egress-gate, dynamic grants, split listeners,
analyst mode), see the [Operations reference](/docs/OPERATIONS.md) in this site.

## Next

Hardening the sandbox egress posture — dynamic grants, the egress gate,
the in-pod GitHub broker, and egress-sink streaming — is covered in
[Tutorial 03 — Sandbox security](/tutorials/03-sandbox-security).