# Agent Harness Adapters (Code Agent, Personal Agent & MCP)

`harness/` connects real 2026 agent harnesses (**Claude Code**, **Codex CLI**, **OpenClaw**, and custom Best-of-N / long-lived session loops) to `AegisPlane-Fork` without adding app-layer sprawl to `internal/`.

## Components

| File | Role | Runtime Primitives Exercised |
| :--- | :--- | :--- |
| [`aegis_client.py`](aegis_client.py) | Stdlib Python SDK with W3C `traceparent` propagation | All Control Plane REST & SICP endpoints |
| [`aegis_mcp.py`](aegis_mcp.py) | Model Context Protocol (JSON-RPC 2.0 stdio) server | Plugs directly into Claude Code, Codex CLI, and OpenClaw |
| [`coding_agent.py`](coding_agent.py) | Best-of-N speculative Coding Agent harness | `POST /v1/fork_groups`, Router PrefixTrie SSE, atomic `Promote` loser abort, `COMMIT` egress capability |
| [`personal_agent.py`](personal_agent.py) | Long-lived Personal Agent session manager | `suspend`, `/sicp/tool-imminent` pre-wake, transparent auto-wake `exec` (`X-Aegis-Wake-Tier`), `READ`/`COMMIT` capabilities |
| [`test_harnesses.py`](test_harnesses.py) | End-to-end integration test suite | Runs against real `bin/aegis -mode=control`, real `PostgreSQL 16`, and real `bin/aegis -mode=router` |

## Connecting Claude Code / Codex CLI via MCP

Start `aegis -mode=control` (with `-cap-secret` enabled for zero-credential egress capability minting), then register the stdio MCP server:

```bash
# Claude Code
claude mcp add aegis -- env \
  AEGIS_CONTROL_URL=http://127.0.0.1:8080 \
  AEGIS_TENANT=dev \
  python3 harness/aegis_mcp.py

# Codex CLI
codex mcp add aegis -- env \
  AEGIS_CONTROL_URL=http://127.0.0.1:8080 \
  AEGIS_TENANT=dev \
  python3 harness/aegis_mcp.py
```

Exposed MCP tools: `sandbox_create`, `sandbox_exec` (auto-wakes dormant `WARM_LOCAL`/`COLD_REMOTE` sandboxes), `sandbox_suspend`, `sandbox_restore`, `sandbox_fork`, `sandbox_promote`, `sandbox_issue_capability`, `sandbox_events`, `sandbox_delete`.

## Running the Integration Tests

```bash
# With PostgreSQL 16 (runs automatically in GitHub Actions CI):
AEGIS_TEST_PG="postgres://aegis:aegis@127.0.0.1:5432/aegis?sslmode=disable" make test-harness
```
