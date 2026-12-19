---
layout: home

hero:
  name: interactive-coding-kubernetes
  text: A Kubernetes workbench for pi coding sessions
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
  - icon: 💬
    title: Slack-Native Factory Workflow
    details: Run the factory from Slack over Socket Mode — /plan, /audit, /solve, /fix, /create slash commands, in-thread !solve / !fix / !create / !submit / !close commands, emoji-reaction draft submission, and an opt-in LLM digest/natural-language submit router (--slack-llm-endpoint).
  - icon: 🔐
    title: Repo-Scope Multi-User RBAC
    details: --auth-repo-scope (SESSION_AUTH_REPO_SCOPE) gates the hub API and Slack commands on each user's GitHub read/write permission, with --slack-user-map identity mapping and SESSION_AUTH_ADMIN_USERS escapes; missing permissions fail closed.
  - icon: 🗄️
    title: Pluggable Object Stores
    details: Session archives in GCS, S3 (--s3-bucket, MinIO-compatible endpoints included), or Azure Blob Storage (--abs-container) alongside the local DirStore — no cloud lock-in.
---

<div class="ick-showcase">

<h2>Factory Board</h2>
<p class="ick-lead">Live GitHub issues, PRs, check statuses, reviews, and attached agent runs in one view.</p>
<img src="/images/factory-board.png" alt="Factory board showing issues, PRs, check statuses, and agent runs" class="ick-frame" />

<h2>Plan Issue Chains</h2>
<p class="ick-lead">Read-only <a href="/guide/factory-and-flow">planner sessions</a> (agents/planner.md) draft multi-issue dependency chains you can review, submit, and queue for autonomous solving directly from the UI — or from Slack via <code>/plan</code>, emoji reactions, and in-thread <code>!submit</code>/<code>!solve</code> commands (see <a href="/tutorials/04-factory-workflow">tutorial 04 — factory workflow</a>).</p>
<img src="/images/chained-issues.png" alt="Planner session drafting a chained set of dependent GitHub issues" class="ick-frame" />

<h2>Plan and Watch Progress in Slack</h2>
<p class="ick-lead">Use slash commands and emoji reactions to plan, submit, solve, audit, and track deployments right from Slack.</p>
<img src="/images/slackboard.png" alt="Slack channel and thread showing a /plan session, per-draft messages submitted via emoji reactions, and live deployment updates" class="ick-frame" />

<h2>Flow DAG &amp; Causal Lineage</h2>
<p class="ick-lead">Release-banded pipeline from planner sessions through issues, PRs, pre-release audits, and tags — hover any node to highlight its full upstream and downstream lineage.</p>
<div class="ick-grid-2">
  <div>
    <img src="/images/flow-board.png" alt="Flow DAG showing release bands and causal pipeline edges" class="ick-frame" />
    <p class="ick-caption">Release bands ordered by semver with cross-band lineage.</p>
  </div>
  <div>
    <img src="/images/flow-highlight.png" alt="Flow DAG with lineage hover highlighting a single release thread" class="ick-frame" />
    <p class="ick-caption">Hovering any node isolates its upstream and downstream path.</p>
  </div>
</div>

<h2>Interactive Sessions</h2>
<p class="ick-lead">Per-session Kubernetes sandboxes with live pod provisioning events, streaming tool calls, pause/resume, and forking.</p>
<div class="ick-grid-2">
  <div>
    <img src="/images/interactive-session.png" alt="Interactive pi coding session in a Kubernetes sandbox" class="ick-frame" />
    <p class="ick-caption">Interactive pi session running inside an isolated sandbox pod.</p>
  </div>
  <div>
    <img src="/images/session-launch-events.png" alt="Live Kubernetes pod events streamed during sandbox provisioning" class="ick-frame" />
    <p class="ick-caption">Inline Kubernetes events stream scheduling, image pulls, and readiness while a sandbox starts.</p>
  </div>
</div>

<h2>Live Transcripts from CI Runners</h2>
<p class="ick-lead">Real-time streaming transcripts, tool-call durations, and compute telemetry archived from autonomous GitHub Actions runner pods.</p>
<img src="/images/sessions.png" alt="Live transcript and telemetry streamed from a CI runner session" class="ick-frame" />

</div>