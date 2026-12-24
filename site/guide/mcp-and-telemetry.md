# MCP server and telemetry

Two programmatic surfaces let you consume what the hub knows without the
UI: a **read-only MCP server** (`POST /mcp`) for agents that inspect prior
runs, and the **telemetry archive** (`metrics.jsonl.gz`, token rollups) for
operators who want per-session compute and LLM cost numbers.

## Read-only MCP server (`POST /mcp`)

`pkg/hub/mcp.go` implements a stateless **Streamable-HTTP JSON-RPC 2.0**
server. It speaks protocol `2025-03-26` (`mcpProtocolVersion`), tolerates
clients announcing `2024-11-05` / `2025-06-18` (negotiated down to the
server version), and is strictly read-only — there is no write surface.

### Auth: repo-scoped bearer tokens

Authentication uses static bearer tokens, each scoped to a set of GitHub
repositories (`owner/repo`, or `*` for all repos). Tokens come from either
(or both, merged) sources:

- `MCP_TOKENS_FILE` — a JSON file path (mounted from a Kubernetes Secret in
  the chart; the Deployment sets it from `mcp.tokensSecretName`).
- `SESSION_HUB_MCP_TOKENS` — the same JSON inline in an environment variable.

The shape is a JSON array of `MCPToken` records:

```json
[{ "id": "ci-bot", "token": "…", "repos": ["wrossmorrow/interactive-coding-kubernetes", "*/infra"] }]
```

Repo allowlists are enforced **per tool call** (token comparison is
constant-time), so one token cannot read another repo's sessions. `/mcp` is
never gated by the trusted-proxy identity layer — it carries its own
bearer. The intended consumer is the ephemeral `agentrunner` pods inspecting
prior runs without write access.

### Tools

| Tool | Purpose |
| --- | --- |
| `list_sessions` | Filterable session list (kind, repo, status, …). |
| `get_session_summary` | One session's metadata summary. |
| `get_session_turns` | Paginated transcript turns for a session. |
| `get_session_patch` | The session's combined workspace patch. |
| `search_session_transcript` | Bounded substring search with snippet context. |
| `get_session_progress` | Board-status outcome for a session's linked issues/PRs: PR state/merged/review_state, checks, automerge-policy verdict, main build, and linked review/fix sessions; each item also pivots on its Task when linked (`task_id`, `task_status`, `external_ref`), and planner sessions list their Tasks (newest-first, capped with a `tasks_truncated` flag); item and task counts are capped with `items_truncated`/`tasks_truncated` flags (fail-open with `board_available:false` when the board surface is unconfigured, and task fields are omitted when no task matches). |
| `get_release_status` | Release-artifact status for a repo tag from hub-owned state only (zero GitHub REST calls): release/deploy/ci job rows from the JobStore (repo+kind+cutoff scoped, with per-row git-ref and tag_matched attribution for rows whose trigger carried a ref; per-row summary/error capped at 2048 chars), post-release deployment records matching the tag (Tag or Version) with their live workload health overlay, and the newest known tag from the board cache. Keys are omitted fail-open when their store is unconfigured, and the response trims trailing deployment then job rows (`deployments_truncated`/`jobs_truncated` flags) to fit the envelope instead of hard-erroring. |

### Response caps

Every tool is bounded, so a hostile or careless client cannot force the
hub to marshal a huge archive payload (limits from the `mcp*` constants in
`pkg/hub/mcp.go`):

| Cap | Default | Max |
| --- | --- | --- |
| Request body | — | 1 MiB (`mcpMaxBodyBytes`) |
| Response size | — | 16 KiB (`mcpMaxResponseBytes`) |
| Summary field length | — | 2048 chars |
| List / turns limit | 10 | 25 / 20 |
| Tool output chars | 1500 | 8000 |
| Search hits | 10 | 25 (±150-char snippet radius) |
| Patch chars | 12000 | 14000 |

## Compute rollups: `metrics.jsonl.gz`

The daemon samples sandbox resources (CPU, throttling, memory, disk, pids,
threads, top processes) and uploads one flat JSON line per sample to
`sessions/<id>/metrics.jsonl.gz` (`MetricsKeyFormat` in
`pkg/sessions/types.go`). The hub is the sole writer: the daemon uploads the
object via `/internal/sessions/{id}/*` and the hub persists it
(`pkg/sessions/uploader.go`).

Each line is self-contained flat JSON — `ts`, `cpu_usec`, `throttled_usec`,
`mem_bytes`/`mem_limit`/`mem_peak`, `disk_used`/`disk_limit`, `pids`,
`threads`, `top_procs` — so archives load straight into DuckDB with no ETL.
The in-memory buffer is capped at 128 samples; on overflow the oldest
samples are thinned evenly (first and newest retained) to stay under the
~4 KB gzipped object target.

**Roll-up.** Every flush and close recomputes `resource_summary` in
`sessions/<id>/metadata.json` (CPU/throttle totals, peaks of memory/disk/
pids/threads, accumulated cumulatively across flushes). Because the summary
rides the same `metadata.json` that `GET /api/sessions` and the analyst
endpoints serialize, per-session totals are exposed with no extra reads.

**Endpoints.** `GET /api/sessions/{id}/metrics` (control plane, same auth as
the UI) and `GET /internal/analyst/sessions/{id}/metrics` (analyst bearer).
Both return `{"sessionId": ..., "samples": [...]}`, 404 when no metrics
object exists.

### DuckDB example

Because every metrics line and every transcript line is flat JSON, the whole
archive is queryable in MotherDuck/DuckDB — e.g. joining samples against
the transcript's `token_usage` to answer *"what % of solve wall time is
CPU-bound compile vs. LLM wait?"*:

```sql
with metrics as (
  select session_id, ts, cpu_usec, throttled_usec, mem_bytes, disk_used
  from read_json_auto('sessions/*/metrics.jsonl.gz')
),
rollup as (
  select session_id,
         max(ts::timestamp) - min(ts::timestamp) as wall_span,
         sum(cpu_usec)/1e6          as cpu_sec,
         sum(throttled_usec)/1e6     as throttled_sec,
         max(mem_bytes)              as peak_mem_bytes
  from metrics group by session_id
)
select r.session_id, r.wall_span, r.cpu_sec, r.throttled_sec, r.peak_mem_bytes,
       t.prompt_tokens, t.completion_tokens, t.turn_count
from rollup r
left join metadata_token_usage t on t.session_id = r.session_id;
```

Comparing `wall_span`, `cpu_sec`, and `throttled_sec` against
`token_usage` separates sandbox-bound time from model-bound time; heavy
`throttled_usec` relative to `cpu_sec` is the signal that a size class is
too small for the workload.

## Token rollups

LLM usage follows the same roll-up pattern. The daemon reports
`get_session_stats`; `TokensFromStats` (`pkg/sessions/uploader.go`)
extracts the token totals and the uploader persists them into
`metadata.json` as `tokens` (`pkg/sessions/types.go`), alongside
`tool_calls` and per-level `message_counts`. The result rides the same
metadata serialization as everything else, so `GET /api/sessions`, the
MCP tools, and any DuckDB export of metadata see per-session token totals
without reading transcripts.

## Operator-local costing (`costing/`)

The repo's `costing/` directory is an **operator-local, gitignored** DuckDB
workspace (`.gitignore`): downloaded archive exports plus local `.duckdb`
files for the queries above. It is deliberately not repo content — clone
the repo, point DuckDB at your own archive export, and keep your queries
there. This guide documents the pattern; nothing under `costing/` is
versioned or shipped.

## See also

- [Factory board and Flow DAG](/guide/factory-and-flow) — the UI surfaces
  built on the same archive.
- Readme "Read-Only Analyst Mode" for the sibling `/internal/analyst/*`
  bearer-token API with the same read-only guarantees.