# Agent Harness Adapters (Code Agent, Personal Agent & MCP)

`harness/` connects real 2026 agent harnesses (**Claude Code**, **Codex CLI**, **OpenClaw**, and custom Best-of-N / long-lived session loops) to `AegisPlane-Fork` without adding app-layer sprawl to `internal/`.

## Components

| File | Role | Runtime Primitives Exercised |
| :--- | :--- | :--- |
| [`aegis_client.py`](aegis_client.py) | Stdlib Python SDK with W3C `traceparent` propagation | All Control Plane REST & SICP endpoints |
| [`aegis_mcp.py`](aegis_mcp.py) | Model Context Protocol (JSON-RPC 2.0 stdio) server | Plugs directly into Claude Code, Codex CLI, and OpenClaw |
| [`coding_agent.py`](coding_agent.py) | Best-of-N speculative Coding Agent harness | `POST /v1/fork_groups`, Router PrefixTrie SSE, atomic `Promote` loser abort, `COMMIT` egress capability |
| [`personal_agent.py`](personal_agent.py) | Long-lived Personal Agent session manager | `suspend`, `/sicp/tool-imminent` pre-wake, transparent auto-wake `exec` (`X-Aegis-Wake-Tier`), `READ`/`COMMIT` capabilities |
| [`../cmd/aegis`](../cmd/aegis) | Daily Go CLI with `session` lifecycle commands and a serial `sandbox_exec` model loop | Repo upload, timeout-bounded execution, protected-baseline patch export, guest verification command |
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

## Personal soak, working-set curve and Worker restart

The stdlib-only [`run_personal_soak.py`](run_personal_soak.py) runs against the real personal deployment. It opens and owns new loopback client SSH forwards, with keepalives and strict host-key checking. It never restarts a failed forward or repeats a failed sample. The Pod-to-ECS reverse forward must already be running. The default SSH aliases are `aegis-ecs` and `gpu-pod`. Set `AEGIS_TENANT` if the tenant differs from `personal`.

```bash
python3 harness/run_personal_soak.py soak --duration-minutes 60 \
  --ecs-ssh aegis-ecs --evidence-dir artifacts/personal/soak60
python3 harness/run_personal_soak.py workingset --ecs-ssh aegis-ecs \
  --evidence-dir artifacts/personal/workingset
python3 harness/run_personal_soak.py worker-restart --ecs-ssh aegis-ecs \
  --evidence-dir artifacts/personal/worker-restart
python3 -m unittest discover -s harness -p 'test_personal_runners.py'
```

Use fresh evidence directories to preserve failed runs. ECS prerequisites are Python 3, `sudo -n` access for runsc, filesystem/process telemetry, PostgreSQL connection sampling and the explicit Worker restart scenario. Services are named `aegis-control`, `aegis-worker` and `aegis-router`. Model provenance uses the configured GPU SSH alias and records probe errors explicitly. The runner leaves service configuration unchanged and checks that Control uses its default 60-second GC interval. Worker retention defaults to 900 seconds and must match `--ops-retention-seconds`. Automatic hibernation should remain disabled in this personal profile.

- `soak` targets one create → exec nonce/file → suspend → resume → state/hash check → diff → destroy cycle every 120 seconds. It performs actual inference and a separate session create/exec/destroy check through its SSH forwards at the start and every ten minutes. Every minute it records service RSS/FDs/restart state, PostgreSQL connections, operation/snapshot marker counts/bytes/age, workspace/checkpoint/repository counts, runsc PIDs/RSS, memory/disk availability and reverse-tunnel health. Resource checks also run around checkpoint samples. A 60-minute duration covers the workload interval. Final cleanup and a full 65-second GC wait add time.
- `workingset` uses 64, 256 and 512 MiB page-touched guest allocations, each held by an init-managed Python process through three checkpoint/restore cycles. Repository input stays fixed at 4,122 bytes plus the same-size nonce file. Records include actual guest and host process RSS, checkpoint bytes, API and Worker stage timings, PID, nonce, memory/file hashes and disk availability. Summary medians include only the recorded samples. They remain a single-node experiment.
- `worker-restart` creates and edits a repository session, starts a persistent nonce process, runs `sudo systemctl restart aegis-worker`, waits for Worker health and checks exec and diff before another suspend/resume cycle and destruction. The Worker unit must preserve runsc sandboxes across its process restart. Verify its cgroup and `KillMode` configuration before this scenario. An inherited sandbox killed by systemd cannot be recovered from an in-memory handle.

Default stop thresholds are 3 GiB available disk, 1 GiB available host RAM, 512 MiB RSS per API service, 1,024 FDs per service, 64 PostgreSQL connections and 64 MiB marker files per kind. Resource count growth is limited relative to the initial baseline. Marker counts allow eight operations per 120-second cycle across retention plus collection slack and initial history. Markers older than retention plus 65 seconds trigger failure. Unexpected service restart, tunnel loss, state/hash mismatch or any failed workload request also fails the run. Thresholds are explicit command-line options. The runner stops adding work, attempts session cleanup, waits one default GC interval and compares remaining filesystem/runsc counts with the initial baseline. It records all errors and exits nonzero when any stage or cleanup fails.

`raw.jsonl` is the complete ordered event stream. `summary.json` contains every raw record one-to-one with sequence numbers, the raw file hash and derived medians. `SHA256SUMS.txt` covers those files, the copied runner and SSH stderr. Transport failures and cleanup failures remain in the evidence. Missing source/model provenance stays explicit and is never filled from historical runs.

The acceptance runner also records provenance in `run.json` and cleans tracked sessions on success or failure. GPU fault injection attempts to restore both supervisor programs in `finally`, then separately records model/Router recovery. A recovery failure is recorded alongside the original failure. The CLI's `--verify` runs in the mutable guest workspace. The agent acceptance scenario additionally checks patch application and pytest in a clean external copy.
