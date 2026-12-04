#!/bin/bash

set -euo pipefail

TOK=$(kubectl -n actions-runners get secret session-history-mcp-interactive-coding-kubernetes -o jsonpath='{.data.token}' | base64 -d)
if [[ -z "$TOK" ]]; then
    echo "Error: empty token from secret session-history-mcp-interactive-coding-kubernetes" >&2
    exit 1
fi

# Should print all 4 read-only tool names
curl -fsS -X POST http://127.0.0.1:8787/mcp \
  -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | jq -r '.result.tools[].name'

# Should return the 3 most recent sessions for interactive-coding-kubernetes
curl -fsS -X POST http://127.0.0.1:8787/mcp \
  -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_sessions","arguments":{"repo":"wrossmorrow/interactive-coding-kubernetes","limit":3}}}' \
  | jq -r '.result.content[0].text' | jq .

# Should return isError: true ("access denied for repo: ...")
curl -fsS -X POST http://127.0.0.1:8787/mcp \
  -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_sessions","arguments":{"repo":"wrossmorrow/github-agent-runner"}}}' \
  | jq '.result'
