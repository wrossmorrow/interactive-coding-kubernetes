# Tutorial 00 — Run locally in 60 seconds

You can run the whole control plane on your laptop — no cluster, no cloud
account, no real model calls — using LocalSpawner and a fake `pi` binary.

## Prerequisites

- Go 1.26+
- Node 22 (drives the fake `pi`)
- [just](https://github.com/casey/just)

## Start the hub

From the repo root:

```bash
just dev
```

That single command:

1. Builds `pi-sessiond` and `session-hub` into `.dev/bin/`.
2. Starts **session-hub on `http://127.0.0.1:8787`** with a DirStore under
   `.dev/store/` and a work directory under `.dev/work/`.
3. Uses `hub.LocalSpawner` — child processes instead of Kubernetes pods — and
   runs each sandbox's `pi-sessiond` with `pi` replaced by
   `node testdata/fake-pi.mjs`, so you get realistic transcripts and session
   lifecycles without any model API access.

Prefer a different port? `just dev port=9000`.

## Tour the UI

Open `http://127.0.0.1:8787` and walk through the four views:

- **Sessions sidebar** — the session inbox fed by `GET /api/sessions` and kept
  live over the `/api/hub/events` SSE stream, with search and kind/status
  filters. Create a session from the UI (or `POST /api/sessions`) and watch it
  stream.
- **Factory board** — the GitHub-backed board view; locally it renders against
  your configured repo data with polling (leader-pinned polling keeps this to
  one replica in HA deployments).
- **Flow view** — the causal-pipeline view: release history → in-flight work →
  what is still Unreleased, computed client-side from board data
  (`ui/static/flow.js`).
- **Per-session metrics** — CPU/memory/disk sampling per session, rolled up
  into `resource_summary` and served from
  `GET /api/sessions/{id}/metrics`.

## Stop

Press **Ctrl-C** to stop the hub. All state lives under `.dev/` (gitignored):

- `.dev/bin/` — built binaries
- `.dev/store/` — DirStore session archive (`metadata.json`, parts,
  `workspace.bundle`, metrics)
- `.dev/work/` — LocalSpawner working directories

Remove `.dev/` to start from scratch.

## Next

Ready for a cluster? Continue with
[Tutorial 01 — First Kubernetes deploy](/tutorials/01-first-k8s-deploy).