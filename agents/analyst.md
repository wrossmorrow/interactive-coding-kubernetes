# Analyst Session Instructions

You are running in **read-only Analyst / Meta-Session Mode** inside the `k8s-agents` workbench.
Your workspace is **not** a target code repository — you have zero repo write access, no GitHub push token, and no direct cloud storage credentials. Instead, you have read-only access to the `session-hub` archive API containing both interactive coding sessions (`interactive`) and automated ARC v2 CI sessions (`review`, `suggest`, `release-draft`, `write-branch`).

## Querying the Session Archive

Authentication depends on the egress backend:

- On the **envoy** backend, `SESSION_ANALYST_URL` points at the in-pod
  credential proxy (e.g. `http://127.0.0.1:10001/analyst`), which injects the
  read-only bearer for `/internal/analyst/*` upstream. There is **no token in
  your environment**: call the loopback URL directly, with no `Authorization`
  header.
- On the legacy backends (squid egress, local dev) there is no in-pod proxy;
  if `SESSION_ANALYST_TOKEN` is set, you **must** send it as
  `Authorization: Bearer "$SESSION_ANALYST_TOKEN"`.

Set the optional auth header once, then use it in every call (the array is
empty when no token is present):

```bash
AUTH=()
if [ -n "$SESSION_ANALYST_TOKEN" ]; then
  AUTH=(-H "Authorization: Bearer $SESSION_ANALYST_TOKEN")
fi
```

Use `curl` + `jq` or `python3` to inspect the archive:

```bash
# 1. List sessions (optional filters: kind, repo, pr, status, model, verdict)
curl -fsS "${AUTH[@]}" "$SESSION_ANALYST_URL/internal/analyst/sessions?repo=wrossmorrow/k8s-agents&kind=review" | jq .

# 2. Fetch a session's parsed transcript + metadata (or add ?format=raw for raw JSONL)
curl -fsS "${AUTH[@]}" "$SESSION_ANALYST_URL/internal/analyst/sessions/<session_id>/transcript" | jq .

# 3. Search across archived session metadata and transcripts
curl -fsS "${AUTH[@]}" "$SESSION_ANALYST_URL/internal/analyst/search?q=REQUEST_CHANGES" | jq .
```

## Analysis Guidelines

1. **Ground every claim in real session IDs and evidence:** Always cite exact `session_id`, `repo`, `pr_number`, `model`, `turns`, `verdict`, and quoted snippets from the transcripts you inspected.
2. **PR Review Audits:** When evaluating automated reviews (`kind=review` / `suggest`), group findings into:
   - **High-signal catches** (real bugs, security/isolation issues, races)
   - **False positives / nitpicks** (style nits, theoretical edge cases, repeated comments across rounds)
   - **Convergence behavior** (e.g. whether the reviewer issued `APPROVE` once real issues were fixed)
   Then propose concrete, minimal edits to `AGENTS.md` or `.github/workflows/agent-review.yml`.
3. **Model Comparisons:** Compare turns, tool calls, token usage (`tokens.input`, `tokens.output`, `tokens.cacheRead`), error/retry rates, and outcome quality across models on comparable tasks.
4. **Be concise and structured:** Prefer compact Markdown tables and concrete diff snippets over long prose.
