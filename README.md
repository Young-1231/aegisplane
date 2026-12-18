# AegisPlane-Fork

[![CI](https://github.com/Young-1231/aegisplane/actions/workflows/ci.yml/badge.svg)](https://github.com/Young-1231/aegisplane/actions/workflows/ci.yml)

A Go runtime for long-lived stateful agents and isolated coding sessions (`~8.0k` non-test LoC, with two core interfaces: `core.SandboxDriver` and `core.InferenceBackend`).

`AegisPlane-Fork` combines:
1. **Durable Stateful Sandbox & Tiered Lifecycle** (`gVisor runsc` + `btrfs` depth-1 CoW + PostgreSQL 16 Active-Active Control with session advisory-lock leader election + S3 `WARM_LOCAL` / `COLD_REMOTE` checkpointing)
2. **Zero-Credential UDS Egress Fencing** (`SO_PEERCRED` + 5-tuple HMAC capability + anti-SSRF + host-side Vault injection + streaming/header/encoding-variant redaction + `OPAQUE -> 409 AMBIGUOUS_HALT`)
3. **Inference-Aware Co-Scheduling** (16-token PrefixTrie logical KV accounting, `Promote`-coupled in-flight SSE cancellation, `vLLM /metrics` `W_q`-driven hysteresis hibernation + `<tool_call>` pre-wake)

The historical dual-node KVM and A800 measurements refer only to the environments listed in [`docs/evidence-ledger.md`](docs/evidence-ledger.md). The personal single-GPU CLI path has verified end-to-end acceptance evidence on **Alibaba Cloud ECS (`ecs.u1-c1m4.xlarge`, Linux 6.8, `btrfs`, `gVisor runsc release-20250210.0`, PG 16) + RTX 4090 (`Qwen/Qwen3.5-9B` FP8 via `vLLM` over reverse SSH tunnel)** in `artifacts/personal/`.

---

## Architecture

```mermaid
flowchart LR
    Client["Agent Harness / Best-of-N Client"] --> CP["aegis -mode=control\nStateless PG16 FSM + 2s Reconciler\nLease/Epoch Fencing + HibernateLoop"]
    Client --> RTR["aegis -mode=router\nPrefixTrie KV Accounting + cache_salt\nPromote SSE Abort + <tool_call> Pre-Wake"]
    CP <--> PG[("PostgreSQL 16\nactors | manifests | events\nworker_leases | egress_ledger")]
    CP -->|"HTTP RPC"| W1["aegis -mode=worker (Node 1)\ngVisor runsc + btrfs depth-1 CoW\nWARM_LOCAL + Egress Supervisor"]
    CP -->|"HTTP RPC"| W2["aegis -mode=worker (Node 2)\nCross-Node COLD_REMOTE Recovery"]
    W1 <--> S3[("S3 Object Store\nSHA-256 Verified Checkpoints")]
    W2 <--> S3
    W1 --- EG["aegis -mode=egress\nUDS SO_PEERCRED + Vault Redaction\nOPAQUE -> 409 AMBIGUOUS_HALT"]
    RTR -->|"SSE + /metrics"| V0["vLLM 0.35.0 (:8000)"]
    RTR -->|"SSE + /metrics"| V1["vLLM 0.35.0 (:8001)"]
    RTR -.->|"/sicp/queue-telemetry\n/sicp/tool-imminent"| CP
```

---

## Verified Real-Hardware Results

### Cloud Sandbox, Multi-Tenancy & Chaos (Alibaba Cloud `2 × ecs.g9i.2xlarge`, Linux `6.8.0-151`, NVMe `btrfs`, `gVisor`)

| Experiment | Measured Result | Raw Artifact |
| :--- | :--- | :--- |
| **`C1` Control `SIGKILL` (10 rounds)** | `10/10` zero-rebuild adopt (`host_pid` unchanged, guest PID `10` + RAM nonce intact) | [`c1_control_sigkill.jsonl`](artifacts/chaos/c1_control_sigkill.jsonl) |
| **`C2` 20-Cycle `gVisor` Checkpoints** | `20/20` four-way fidelity; Suspend P50 `72.3 ms` / P95 `73.8 ms`; Restore P50 `100.2 ms` / P95 `105.3 ms` | [`c2_gvisor_20cycles.jsonl`](artifacts/chaos/c2_gvisor_20cycles.jsonl) |
| **`C3` Cross-Node `worker-1` Kill + Partition** | `kill -9 worker-1` + `iptables DROP` → `epoch 1->2` → S3 restore on `worker-2` in `19.12 s` (incl. `15 s` lease TTL); RAM nonce + `git diff` + PID `18` intact; zero split-brain | [`c3_cross_node_cold_restore.jsonl`](artifacts/chaos/c3_cross_node_cold_restore.jsonl) |
| **`C4` S3 Crash Cuts & Tamper Detection** | Orphan `PREPARING` swept to `GC_DONE`; 1-byte S3 tamper rejected (`checksum mismatch`); superseded manifest cleaned on S3 (`0` objects left) & disk | [`c4_s3_crash_cuts.jsonl`](artifacts/chaos/c4_s3_crash_cuts.jsonl) |
| **`C5` Zero-Credential Egress & `OPAQUE` Halt** | SSRF `403`, wrong phase `403`, cross-tenant `403`, Vault `[REDACTED]`; mid-flight `kill -9 egress` auto-respawned in `125.3 ms` → retry `409 AMBIGUOUS_HALT` (`side_effects == 1`) | [`c5_egress_ambiguous_halt.jsonl`](artifacts/chaos/c5_egress_ambiguous_halt.jsonl), [`c5_selfheal_redaction_isolation.jsonl`](artifacts/chaos/c5_selfheal_redaction_isolation.jsonl) |
| **Heavy-Load Tiered Restore (`512 MB` RAM / `100 MB` WS)** | `521.3 MiB` checkpoint: Suspend `1,885.2 ms`, **`WARM_LOCAL` `232.0 ms`** vs `COLD_REMOTE` `981.4 ms` (**`4.23×`** speedup), `0` leaked subvolumes | [`heavy_load_tiered_breakdown.jsonl`](artifacts/chaos/heavy_load_tiered_breakdown.jsonl) |
| **Noisy-Neighbor Isolation (Same Host)** | Attacker fork-bomb capped at `99` PIDs, 5 GiB memory-bomb `OOMKill` (`exit 137`); victim Exec P50 `18.1 -> 17.7 ms`, cross-tenant APIs `404` | [`multitenant_noisy_neighbor.jsonl`](artifacts/chaos/multitenant_noisy_neighbor.jsonl) |
| **16 Concurrent Live `gVisor` Sandboxes** | `13.8 MB/sandbox` (`220.2 MB` total, `146.6 MB` reclaimed on suspend); 16-create `279.3 ms`; 16-`WARM_LOCAL` restore `271.8 ms` (`P95 137.5 ms`) | [`density_16_sandboxes.jsonl`](artifacts/chaos/density_16_sandboxes.jsonl) |
| **`C8` 4-Hour Multi-Tenant Soak (`14,415 s`)** | `7,009` actors across 6 tenants: `638` Personal cycles (`480` warm `P50 90.3 ms`, `158` cold S3 `P50 102.7 ms`, `0` fidelity fails); `1,399` Best-of-4 forks + promotes (`1.20 ms`) + egress checks (`0` leaks); `15` `kill -9` Active-Active leader failovers (`P50 252.9 ms`, `0` split-brain); `11` noisy-neighbor attacks (`Exec P99 44.5 ms`, `0` cross-tenant fails); post-GC `s3_files=0`, flat RSS (`21/24/66 MiB`) & FDs (`11/17/13`), `1` transient error | [`soak_multitenant_4h.jsonl`](artifacts/chaos/soak_multitenant_4h.jsonl) |

### Real Coding-Agent Inference Co-Scheduling (NVIDIA A800 80GB, Dual `vLLM 0.35.0`, `Qwen2.5-Coder-7B-Instruct`, Cold-APC Fair)

| Experiment | Measured Result | Raw Artifact |
| :--- | :--- | :--- |
| **Eval 1A Constrained KV (`8×8=64`, `max_tokens=256`)** | `B3` PrefixTrie eliminates **`134 -> 0`** false `429` admission rejections vs `B2` Flat at matched physical GPU decode throughput (`~1,280 tok/s`) | [`ablation_real_coding_traces.jsonl`](artifacts/eval/ablation_real_coding_traces.jsonl) |
| **Eval 1B Dual-Backend (`4×8=32`, `max_tokens=256`)** | `B3` completes in `8.61 s` (**`1.80×`** faster than Dual-RR `15.51 s`, E2E P95 `4,596.8` vs `7,991.1 ms`; edges upstream Python `ThunderAgent` `8.71 s`) | [`ablation_real_coding_traces.jsonl`](artifacts/eval/ablation_real_coding_traces.jsonl) |
| **`C6b` Best-of-4 `Promote` SSE Abort (`max_tokens=512`)** | `3/3` losers cancelled in **`<= 2.72 ms`** (at `32–33` tokens), saving **`1,439` decode tokens (`93.7%`)**; winner `512/512` uninterrupted | [`c6_midstream_fi08_and_promote_abort.jsonl`](artifacts/eval/c6_midstream_fi08_and_promote_abort.jsonl) |
| **`C6a` Mid-Stream `FI-08` (`SIGKILL vLLM-0`)** | Physical `killpg` with `8/8` streams active (`10–11` tokens streamed) → `8/8` logical-step recovered on `vLLM-1`, `8/8` post-kill wave `0` errors | [`c6_midstream_fi08_and_promote_abort.jsonl`](artifacts/eval/c6_midstream_fi08_and_promote_abort.jsonl) |
| **`C7` Live `vLLM /metrics` & `<tool_call>` Pre-Wake** | Real `Qwen2.5-Coder` `<tool_call>` fired `POST /sicp/tool-imminent`; cloud `HibernateLoop` pre-wake restored `COLD_REMOTE` gVisor in `158.8 ms` | [`c7_real_vllm_hibernate_loop.jsonl`](artifacts/eval/c7_real_vllm_hibernate_loop.jsonl), [`c7_hibernate_loop_cloud.jsonl`](artifacts/chaos/c7_hibernate_loop_cloud.jsonl) |

---

## Agent Harness Integration (`harness/`)

`AegisPlane-Fork` keeps `internal/` pure runtime (`exact 2` core interfaces) and exposes thin, stdlib-only adapters in [`harness/`](harness/README.md) for real 2026 agent harnesses:

- **MCP Server (`harness/aegis_mcp.py`)**: JSON-RPC 2.0 stdio adapter pluggable into **Claude Code** (`claude mcp add`) and **Codex CLI** (`codex mcp add`) exposing `sandbox_create`, `sandbox_exec` (transparently auto-wakes dormant `WARM_LOCAL`/`COLD_REMOTE` sandboxes via `X-Aegis-Wake-Tier`), `sandbox_suspend`, `sandbox_restore`, `sandbox_fork`, `sandbox_promote`, `sandbox_issue_capability` (`POST /v1/actors/{uid}/capabilities`), `sandbox_events`, and `sandbox_delete`.
- **Code Agent Harness (`harness/coding_agent.py`)**: Best-of-N speculative coding loop (CoW `fork_group` → concurrent shared-prefix Router SSE → in-sandbox test verify → atomic `Promote` cancelling losing SSE streams → `COMMIT`-phase zero-credential capability).
- **Personal Agent Harness (`harness/personal_agent.py`)**: Long-lived stateful session manager (`session_id -> actor_uid` persistence → idle hibernation → `/sicp/tool-imminent` pre-wake → transparent auto-wake exec → `READ`/`COMMIT` phase-scoped capabilities).
- **Live E2E Suite (`make test-harness`)**: Runs in GitHub Actions CI against real `bin/aegis -mode=control`, `PostgreSQL 16`, and `bin/aegis -mode=router`.

## Personal Single-GPU Coding Runtime

The CLI provides explicit session lifecycle commands and a serial tool-calling loop. For local use, expose the loopback-only Control and Router endpoints through SSH, then set `AEGIS_CONTROL_URL`, `AEGIS_ROUTER_URL`, and `AEGIS_TENANT`.

```bash
aegis session create --repo ./myrepo --json
aegis session list --json
aegis session exec <actor-uid> --timeout 10s -- python3 -m pytest -q
aegis session diff <actor-uid> > change.patch
aegis session suspend <actor-uid>
aegis session resume <actor-uid>
aegis session destroy <actor-uid> --wait

aegis run --repo ./myrepo --task 'Fix the configuration merge bug' --verify 'python3 -m pytest -q'
```

`aegis run` writes `change.patch`, `run.json`, and `trace.jsonl` beside the source repository in a new `.aegis-run-<actor-uid>` directory. It does not apply the patch to the local checkout. The trace contains model messages and tool results, so use repositories without secrets when retaining it. The verified personal profile runs one `Qwen/Qwen3.5-9B` FP8 `vLLM` process on an RTX 4090 behind a loopback reverse SSH tunnel to the ECS Router (`-vllm1 ""`, single admitted chat request). See [`deploy/personal/README.md`](deploy/personal/README.md) for setup, and [`harness/test_personal_e2e.py`](harness/test_personal_e2e.py) for the 4 real-deployment acceptance checks (no mocks).

---

## Documentation

- **Evidence Ledger**: [`docs/evidence-ledger.md`](docs/evidence-ledger.md) (every claim mapped to artifact + SHA-256 + honest limits)
- **A800 Inference Evaluation**: [`docs/A800_BENCHMARK_RESULTS.md`](docs/A800_BENCHMARK_RESULTS.md)
- **Architecture Spec**: [`docs/ARCHITECTURE_V3.md`](docs/ARCHITECTURE_V3.md)
- **ADRs**:
  - [`001-gvisor-btrfs-tiered-storage.md`](docs/adr/001-gvisor-btrfs-tiered-storage.md)
  - [`002-pg-stateless-control-and-fencing.md`](docs/adr/002-pg-stateless-control-and-fencing.md)
  - [`003-zero-credential-egress-ambiguous-halt.md`](docs/adr/003-zero-credential-egress-ambiguous-halt.md)
  - [`004-tree-aware-kv-accounting-and-hysteresis.md`](docs/adr/004-tree-aware-kv-accounting-and-hysteresis.md)
- **Real-Hardware Postmortems**:
  - [`001-runsc-detach-pipe-hang.md`](docs/postmortems/001-runsc-detach-pipe-hang.md) (`runsc --detach` FD 254/255 pipe hang)
  - [`002-foreground-reconciler-lock-race.md`](docs/postmortems/002-foreground-reconciler-lock-race.md) (foreground HTTP vs 2s Reconciler lock race)
  - [`003-s3-unpack-uid-clobber.md`](docs/postmortems/003-s3-unpack-uid-clobber.md) (S3 tarball unpack clobbering `uid=1000` `/workspace`)
  - [`004-gvisor-originexec-restore-sigkill.md`](docs/postmortems/004-gvisor-originexec-restore-sigkill.md) (gVisor `restore.go:661-671` `OriginExec` SIGKILL)
  - [`005-orphan-egress-and-remote-subvol-leak.md`](docs/postmortems/005-orphan-egress-and-remote-subvol-leak.md) (`kill -9 worker` orphaned egress UDS + `remote-*` subvolume leaks)
  - [`006-gvisor-cgroupv2-shared-slice-ebusy.md`](docs/postmortems/006-gvisor-cgroupv2-shared-slice-ebusy.md) (gVisor `cgroup_v2.go:220-245` shared parent slice `EBUSY`)
  - [`007-longrun-btrfs-and-manifest-gc-leak.md`](docs/postmortems/007-longrun-btrfs-and-manifest-gc-leak.md) (long-horizon `workspaces/*` btrfs subvolume & terminated-actor `COMMITTED` manifest GC leak found during `C8` preflight)

---

## Build & Quickstart

```bash
# 1. Build, vet, race-test, interface guard (exact 2), and LoC check (~15s)
make all && make loc-check

# 2. Run zero-dependency live Router Quickstart & Harness tests (macOS/Linux, ~3s):
#    compiles bin/aegis -mode=router against two local mock SSE backends,
#    runs a Best-of-4 shared-prefix fanout, and verifies mid-stream Promote abort
make demo && make test-harness

# 3. Verify raw cloud & A800 artifact checksums
(cd artifacts/chaos && shasum -a 256 -c SHA256SUMS.txt)
(cd artifacts/eval  && shasum -a 256 -c SHA256SUMS.txt)

# 4. Cross-compile Linux amd64 binary for cloud KVM / GPU nodes
GOOS=linux GOARCH=amd64 go build -o bin/aegis-linux-amd64 ./cmd/aegis
```

## Explicit Non-Goals
- **No app-layer integrations** (no IM bots, no Cron schedulers, no RAG/vector memory stores).
- **No Kubernetes CRD / etcd / NATS / OTel collector sprawl** — single static Go binary (`-mode=control|worker|egress|router|replay`).
- **No external `LMCache` KV offload** (`0.4.x` ABI-incompatible with `vLLM 0.35.0`) and **no multi-GB `userfaultfd` / `btrfs send -p` incremental streaming** (documented explicitly as the >1–2 GiB scaling boundary in ADR-001).
