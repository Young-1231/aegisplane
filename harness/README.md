# Agent Harness Adapters (Code Agent, Personal Agent & MCP)

`harness/` connects real 2026 agent harnesses (**Claude Code**, **Codex CLI**, **OpenClaw**, and custom Best-of-N / long-lived session loops) to `AegisPlane-Fork` without adding app-layer sprawl to `internal/`.

## Components

| File | Role | Runtime Primitives Exercised |
| :--- | :--- | :--- |
| [`aegis_client.py`](aegis_client.py) | Stdlib Python SDK with W3C `traceparent` propagation | All Control Plane REST & SICP endpoints |
| [`aegis_mcp.py`](aegis_mcp.py) | Model Context Protocol (JSON-RPC 2.0 stdio) server | Plugs directly into Claude Code, Codex CLI, and OpenClaw |
| [`coding_agent.py`](coding_agent.py) | Best-of-N speculative Coding Agent harness | `POST /v1/fork_groups`, Router PrefixTrie SSE, atomic `Promote` loser abort, `COMMIT` egress capability |
| [`personal_agent.py`](personal_agent.py) | Long-lived Personal Agent session manager | `suspend`, `/sicp/tool-imminent` pre-wake, transparent auto-wake `exec` (`X-Aegis-Wake-Tier`), `READ`/`COMMIT` capabilities |
| [`../cmd/aegis`](../cmd/aegis) | Daily Go CLI with `session` lifecycle commands and a serial `sandbox_exec` model loop | Repo upload, timeout-bounded execution, protected-baseline patch export, independent verification |
| [`test_personal_e2e.py`](test_personal_e2e.py) | Real single-GPU deployment acceptance runner | Session lifecycle, three model repair tasks, hostile repository archives, and tunnel/vLLM outage recovery |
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

## Personal Deployment Acceptance

The personal acceptance runner requires a live Control/Worker/Router, the Pod's real vLLM process, an installed `aegis` CLI, and the SSH aliases described in [`../deploy/personal/README.md`](../deploy/personal/README.md). It never falls back to mock services.

```bash
python3 harness/test_personal_e2e.py lifecycle --ecs-ssh aegis-ecs \
  --control-restart-command "sudo supervisorctl restart aegis-control" \
  --evidence-dir artifacts/personal/lifecycle
python3 harness/test_personal_e2e.py agent --model aegis-coder --evidence-dir artifacts/personal/agent
python3 harness/test_personal_e2e.py repo-safety --ecs-ssh aegis-ecs --evidence-dir artifacts/personal/repo-safety
python3 harness/test_personal_e2e.py gpu-outage --gpu-ssh gpu-pod --evidence-dir artifacts/personal/gpu-outage
```

Supply `AEGIS_CONTROL_URL`, `AEGIS_ROUTER_URL`, and `AEGIS_TENANT` through the SSH forwards. Lifecycle validation also requires `--control-restart-command` and `--ecs-ssh`. Each run writes raw command output, event records, versions, exit status, and SHA-256 sums. Run the GPU outage test only when stopping and restarting the configured `vllm` and `tunnel` supervisor programs is safe.
