# Tutorial 03 — Sandbox security: egress hardening

This tutorial takes the [Tutorial 01](/tutorials/01-first-k8s-deploy) sandbox
egress posture from the static Envoy default to a fully hardened deployment:
dynamic grants with the central proctor, outer-tunnel egress gating
(EGR-01), the in-pod GitHub broker (EGR-15b), and ALS egress-sink streaming
for audit logs. Each step is independently optional — flip one value group at
a time and verify before moving on.

## 1. Start from the static Envoy default (EGR-00)

Envoy (`sandbox.egress.backend: envoy`) is the only supported backend — Squid
was retired under EGR-00. The default posture is the **static Envoy bootstrap**:
one envoy sidecar enforces the egress allowlist inside the bootstrap itself
(one virtual host per allowlisted domain, SNI-checked CONNECT tunnels, and the
ratified `403 EGRESS_HOST_NOT_ALLOWED` denial for everything else). No
`EgressGrant` CRD, no central proctor, no Kubernetes-API egress rule, and no
ServiceAccount token in the sandbox pod.

```yaml
sandbox:
  egress:
    backend: envoy            # the only supported backend
    dynamicGrants:
      enabled: false          # static Envoy mode (default)
```

This is already a solid posture for most installs. The remaining steps add
capabilities on top of it — do them in order.

## 2. Dynamic grants + the central proctor

Dynamic grants restore the two-sidecar model: a per-pod `decision-point`
sidecar serves `ext_proc` over a pod-private Unix socket, enforces the
allowlist + live `EgressGrant` CRs, and escalates unknown hosts to the central
proctor (TLS gRPC on `:8443`, TokenReview-authenticated).

First install the proctor stack from `wrossmorrow/github-agent-runner` — the
`EgressGrant` CRD (`agentrunner.wrossmorrow.org/v1alpha1`) and the proctor
deployment (the v0.8.0 chart moved from `agentrunner-envoyegress`):

```bash
helm upgrade --install agentrunner-egress-proctor \
  oci://ghcr.io/wrossmorrow/charts/agentrunner-egress-proctor \
  --namespace agentrunner-egress --create-namespace
```

The install must distribute the `proctor-ca` ConfigMap (`ca.crt`) into the
sandbox namespace **before** sandbox pods roll — decision-point v0.8.0+ fails
at startup without its `--proctor-ca`/`--proctor-token` pair. If your cluster
exposes a private (RFC1918) Kubernetes API endpoint, also list its `/32` CIDR(s)
so decision-point can watch `EgressGrant`s through `NetworkPolicy/sandbox-isolation`:

```yaml
sandbox:
  egress:
    dynamicGrants:
      enabled: true           # opt into the two-sidecar model
    # decisionPointImage defaults to the version-pinned
    # ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0
    proctorAddress: agentrunner-envoyegress.agentrunner-egress.svc.cluster.local:8443
    proctorCAConfigMap: proctor-ca
    proctorTokenAudience: agentrunner-egress-proctor
    kubernetesApiCidrs: []    # e.g. ["10.0.0.4/32"] for a private API endpoint
```

Approvals default to `approvals: patch` (the hub JSON-patches the `EgressGrant`
CR). `sandbox.egress.approvals: rpc` routes decisions through the proctor's
`EgressService` instead — it requires `dynamicGrants.enabled: true` (the chart
render fails fast otherwise) and the hub's namespace in the proctor install's
`TLS_DISTRIBUTION_NAMESPACES`.

Verify:

```bash
kubectl get crd egressgrants.agentrunner.wrossmorrow.org
kubectl -n agentrunner-egress rollout status deploy/agentrunner-egress-proctor
kubectl -n interactive-sessions get cm proctor-ca
```

## 3. Egress-gate outer-tunnel gating (EGR-01)

Setting `sandbox.egress.gateAddress` turns on EGR-01: SNI-validated CONNECT
tunnels hop through the in-pod Envoy credential-injector to the cluster
egress-gate Service (mTLS + projected gate token) instead of dialing upstream
directly. All four `gate*` values empty/unset = gate off with a byte-identical
render.

```yaml
sandbox:
  egress:
    gateAddress: egress-gate.egress-gate.svc.cluster.local:9443
    gateCAConfigMap: ""       # defaults to egress-gate-ca when gating is on
    gateAudience: ""          # defaults to agentrunner-egress-gate; must match
                              # the egress-gate install's TokenReview audience
    gateDNSServers:           # REQUIRED with gateAddress — cluster resolver
      - 169.254.20.10         # IPv4 literals the gate's scoped DNS rule admits
```

Rollout prerequisites (README "Egress-gate outer-tunnel gating"):

1. **CA distribution** — the gate CA ConfigMap (`ca.crt`, name
   `sandbox.egress.gateCAConfigMap`) must be distributed into the sandbox
   namespace **before** sandbox pods roll; in-pod Envoy pins it as the trusted
   CA for the gate's serving certificate.
2. **Reachability** — the gate Service must be reachable from sandboxes on its
   port; the rendered sandbox NetworkPolicy carries a dedicated egress-gate
   rule derived from the gate address.
3. **DNS scoping** — gating pins `dnsPolicy: None` (EGR-03 DNS lockdown), so an
   empty `gateDNSServers` list leaves pods with no resolver at all.
4. **Flip + rollback** — set the `gate*` values per environment to flip gating
   on; unset them again to roll back. Any gate knob set without `gateAddress`
   fails hub startup rather than silently dropping the gate.

## 4. In-pod GitHub broker (EGR-15b)

The broker opts interactive sandbox pods into a policy-gated in-pod GitHub
broker: the `agent` container loses its `/tokens` mount and all `gh`/git
traffic rides `gh-broker` in the `github-auth` sidecar, bound to
`127.0.0.1:8585` (issue #436).

```yaml
sandbox:
  githubApp:
    enabled: true
    appId: "<app id>"
    installationId: "<installation id>"
    broker: true              # EGR-15b in-pod gh-broker on 127.0.0.1:8585
```

Requires base images shipping `gh-broker` + the dual-mode `gh` shim
(`agentrunner-github-auth` + toolchain images). It only affects interactive
sessions with a repo — zero-repo interactive sessions keep the legacy
`/tokens` mount because `gh-broker` needs `GITHUB_REPO_NAME`.

## 5. ALS egress-sink streaming (#447)

For an audit trail of every allow/deny decision, stream structured Envoy
access logs to an egress-sink collector over gRPC/h2c (ALS). This is strictly
telemetry: **fail-open** — Envoy drops logs when the sink is unreachable and
sandbox egress is never blocked by sink health.

```yaml
sandbox:
  egress:
    sinkAddress: egress-sink.egress-sink.svc.cluster.local:9090
    sinkNamespace: ""         # defaults to egress-sink; a namespace embedded
                              # in the address (<svc>.<ns>.svc) takes precedence
```

- The host **must** be an in-cluster Service DNS name
  (`<svc>.<ns>.svc[.cluster.local]`) — hub startup validation rejects
  anything else, because `NetworkPolicy` cannot scope the sink egress rule to
  an external host.
- On the hub the same knobs are the `--k8s-egress-sink-address` /
  `--k8s-egress-sink-namespace` flags (`K8S_EGRESS_SINK_ADDRESS` /
  `K8S_EGRESS_SINK_NAMESPACE`); setting a namespace without an address fails
  startup.
- Empty `sinkAddress` = sink off, byte-identical render to the pre-#447 chart.

## Verify

With any of the modes above active, every sandbox pod enforces the same
allowlist. From a running sandbox pod, request a **non-allowlisted** host
through the in-pod Envoy proxy and expect the ratified denial:

```bash
POD=$(kubectl -n interactive-sessions get pod -l app.kubernetes.io/component=sandbox \
  -o jsonpath='{.items[0].metadata.name}')

kubectl -n interactive-sessions exec "$POD" -c agent -- \
  curl -sS -o /dev/null -w '%{http_code}\n' \
  -x http://127.0.0.1:10000 https://example.com
# expect: 403

kubectl -n interactive-sessions exec "$POD" -c agent -- \
  curl -sS -x http://127.0.0.1:10000 https://example.com
# expect body containing: EGRESS_HOST_NOT_ALLOWED
```

And the positive control — an allowlisted host must succeed:

```bash
kubectl -n interactive-sessions exec "$POD" -c agent -- \
  curl -sS -o /dev/null -w '%{http_code}\n' \
  -x http://127.0.0.1:10000 https://github.com
# expect: not 403
```

With the egress-sink enabled, the sink's logs should also carry one record per
probed request (fail-open: absence of sink logs must never change the 403).

## Next

The full autonomous loop — planner sessions, solve/fix PRs, review wake-ups,
and release cuts — is covered in
[Tutorial 04 — Factory workflow](/tutorials/04-factory-workflow).