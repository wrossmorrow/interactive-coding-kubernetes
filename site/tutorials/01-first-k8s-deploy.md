# Tutorial 01 — First Kubernetes deploy

Deploy the control plane to any Kubernetes cluster with the published Helm OCI
chart. No ingress controller, no LoadBalancer, no public DNS required — you
access the UI through a zero-ingress tunnel.

## Install

```bash
helm upgrade --install k8s-agents oci://ghcr.io/wrossmorrow/charts/k8s-agents \
  --namespace session-system --create-namespace \
  --set gcs.bucket=<bucket>
```

The chart deploys `session-hub` plus its sandbox namespace and renders the
sandbox infrastructure (Envoy egress sidecar, `NetworkPolicy/sandbox-isolation`,
no automounted service-account tokens). `gcs.bucket` points at the object
store the hub writes session archives to (`metadata.json`, parts,
`workspace.bundle`, metrics); an empty bucket falls back to local DirStore,
which is fine only for local dev.

## Access the UI — zero ingress

From the repo root (or with the CLI installed):

```bash
just ui
```

`just ui` runs `go run ./cmd/k8s-agents ui --port 8787`, which opens a
`kubectl port-forward` to `svc/session-hub` in `session-system` and serves it
on `http://127.0.0.1:8787`. The CLI runs the tunnel under a self-healing
watchdog: if the port-forward drops, it reconnects automatically.

Then open `http://127.0.0.1:8787` and create your first session — the hub
spawns a sandbox pod with the `pi-sessiond` daemon and the Envoy egress
sidecar.

Points worth knowing:

- **Zero ingress by design** — there is no LoadBalancer or Ingress to stand
  up; the port-forward tunnel is the supported access path for operators.
- **Sandboxes hold no cloud credentials** — they upload their archive to the
  hub (`/internal/sessions/{id}/*`), and the hub is the sole writer to GCS.
- **Egress is allowlisted** — sandbox egress goes through the Envoy sidecar;
  non-allowlisted hosts get `403 EGRESS_HOST_NOT_ALLOWED`.

## Next

Production hardening — OAuth-ready auth, Postgres-backed HA, and the GitHub
App webhook — is covered in
[Tutorial 02 — HA + OAuth](/tutorials/02-ha-and-oauth).