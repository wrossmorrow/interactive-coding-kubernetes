---
layout: home

hero:
  name: interactive-coding-kubernetes
  text: The Kubernetes workbench for pi coding sessions
  tagline: A model-agnostic control plane for interactive pi sessions — and the UI for an autonomous GitHub agent factory. Sandboxes hold zero cloud credentials.
  actions:
    - theme: brand
      text: Start Here
      link: /tutorials/00-local-dev
    - theme: alt
      text: Deploy on Kubernetes
      link: /tutorials/01-first-k8s-deploy
    - theme: alt
      text: GitHub
      link: https://github.com/wrossmorrow/interactive-coding-kubernetes
    - theme: alt
      text: agentrunner ↗
      link: https://agentrunner.wrossmorrow.org

features:
  - icon: 🫧
    title: Ephemeral K8s Sandboxes
    details: Per-session pi-sessiond pods with pause-to-zero — the pod is deleted but workspace.bundle and the transcript offset are preserved — plus one-click resume and POST /api/sessions/{id}/fork to branch from a paused or archived session.
  - icon: 📋
    title: Factory Board & Flow
    details: A GitHub-backed board (pkg/hub/board_* with leader-pinned polling) alongside the UI's causal-pipeline "flow" view — release history, in-flight work, and what is still Unreleased (ui/static/flow.js).
  - icon: 🛡️
    title: Defense-in-Depth Isolation
    details: Envoy SNI allowlist (403 EGRESS_HOST_NOT_ALLOWED), optional egress-gate (EGR-01) outer tunneling (sandbox.egress.gate*), in-pod credential proxy on 127.0.0.1:10001 (EGR-14a), policy-gated in-pod gh-broker on 127.0.0.1:8585 (EGR-15b), AutomountServiceAccountToken=false and NetworkPolicy/sandbox-isolation for a PSS-restricted posture.
  - icon: 🧩
    title: Zero-Build UI + HA Control Plane
    details: An embedded no-bundler SPA (ui/), optional Postgres state + event log and a GCS archive (gcs.bucket), live SSE (/api/hub/events), a read-only POST /mcp endpoint, Kubernetes events, and per-session resource telemetry.
---

<!--
  Screenshots placeholder:

  Drop UI screenshots into site/public/images/ (e.g. site/public/images/
  sessions-sidebar.png, factory-board.png, flow.png, metrics.png) and
  reference them from markdown with:

      ![Sessions sidebar](/images/sessions-sidebar.png)

  Do not commit binary screenshots yet — add them when the visuals are
  final.
-->