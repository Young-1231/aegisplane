# AegisPlane-Fork

[![CI](https://github.com/Young-1231/aegisplane/actions/workflows/ci.yml/badge.svg)](https://github.com/Young-1231/aegisplane/actions/workflows/ci.yml)

A Go runtime for persistent gVisor coding sessions, with btrfs checkpoints, PostgreSQL lifecycle state and a single-GPU inference gateway.

## 1. Current Personal ECS + RTX 4090 Deployment & Trust Boundary

The personal deployment uses one Alibaba Cloud ECS host (`ecs.u1-c1m4.xlarge`, 4 vCPU / 16 GiB, Ubuntu 24.04, btrfs, runsc, PostgreSQL 16) and one RTX 4090 24 GB Pod serving `Qwen/Qwen3.5-9B` with FP8, Triton GDN prefill and the `qwen3_coder` tool parser.

```mermaid
flowchart LR
    CLI["Personal CLI"] -->|"SSH local forwards"| ECS["ECS loopback APIs\nControl · Worker · Router"]
    ECS --> PG[("PostgreSQL 16")]
    ECS --> Sandbox["gVisor + btrfs\nworkspace · checkpoint · private Git baseline"]
    ECS -->|"Loopback reverse SSH forward"| GPU["RTX 4090\nSingle vLLM process"]
```

One trusted owner accesses private APIs over SSH. Sandboxes have 2 GiB RAM, one vCPU and 128 PIDs. Worker storage operations require 2 GiB free disk. Per-session disk quotas are absent. Repository archives are limited to 64 MiB, 8 MiB per file and 10,000 entries. This deployment has a single local Worker and local repository baselines.

The personal Chat Completions endpoint admits one non-streaming request. Excess requests receive 503 with `Retry-After`. It chooses a healthy backend through a separate admission path. Historical PrefixTrie scheduling and SSE failover have their own API path and experiments.

Build with `go build -o bin/aegis ./cmd/aegis`. Follow [personal deployment setup](deploy/personal/README.md) for service flags, the model profile and SSH forwarding, then export `AEGIS_CONTROL_URL`, `AEGIS_ROUTER_URL` and `AEGIS_TENANT`.

```bash
aegis session create --repo ./myrepo --json
aegis session exec <actor-uid> --timeout 10s -- python3 -m pytest -q
aegis session suspend <actor-uid>
aegis session resume <actor-uid>
aegis session diff <actor-uid> > change.patch
aegis session destroy <actor-uid> --wait

aegis run --repo ./myrepo --task 'Fix the configuration merge bug' \
  --verify 'python3 -m pytest -q'
```

`--verify` executes inside the guest workspace, including any model-modified tests. The acceptance harness separately applies the exported patch to a clean local copy and runs pytest there. `aegis run` leaves the source checkout unchanged and writes `change.patch`, `run.json` and `trace.jsonl` beside it. Traces can contain sensitive repository and task content.

## 2. Verified Acceptance & Known Limitations

The [evidence ledger](docs/evidence-ledger.md) records scope and provenance gaps for each environment.

| Personal evidence | Observed result |
| --- | --- |
| [Lifecycle](artifacts/personal/lifecycle/) | Five checkpoint/restore cycles preserved guest PID, memory nonce and dirty-file hash. Control restart and guest process-group timeout were exercised. |
| [Agent](artifacts/personal/agent/) | Three repair tasks completed real model/tool loops and passed exported-patch tests in clean local copies. This is a three-task demonstration. |
| [Repository safety](artifacts/personal/repo-safety/) | Hostile archives were rejected and guest Git metadata tampering left protected-baseline diff unchanged. |
| [GPU outage](artifacts/personal/gpu-outage/) | Session operations continued during a model/tunnel outage and inference subsequently recovered. |
| [Performance and failed soak](artifacts/personal/perf/) | Eleven concurrent-lifecycle samples completed. The initial remote forwarded soak completed **1/20**, with **19 failures**. A separate local 20/20 survives only as an unverified summary. |
| [Worker restart](artifacts/personal/worker-restart/) | Live `aegis-worker` restart mid-session preserved guest state; rehydrated handle served `exec`, `diff`, `suspend`, `resume` and `destroy` cleanly. |
| [Working-set curve](artifacts/personal/workingset/) | 64 / 256 / 512 MiB touched guest RAM (3 cycles each, `9/9` PASS): median `suspend/restore` `1131/1062 ms`, `1501/1398 ms`, `2606/2293 ms` (`1.87–2.90 MB` checkpoints). |
| [60-minute soak](artifacts/personal/soak60/) | Clean commit `a4ad502` (`git_dirty: false`), default 1m GC & 15m marker retention: `30/30` cycles, `6/6` forwarded `Qwen3.5-9B` checks, `0` failures across `121` samples; markers bounded `24→39→22` (`0` expired), btrfs free flat at `39.32 GiB`, RSS flat (`~21–22 MiB`). |

Old personal runs omit dirty-source and deployed-binary hashes and model revisions. Their recorded Git HEAD predates the added personal features. Checksums preserve those files but cannot establish their precise build provenance. Inference latency variation lacks cache-hit counters and a controlled cache comparison.

Successful Worker RPC responses are retained for 15 minutes by default (`-ops-retention`). Duplicate in-flight operation IDs share one execution. Marker GC runs at least once per minute, with snapshot markers also reaped during manifest deletion or permanent actor destruction when idle. Marker storage scales with the request rate over that window. A crash between a runtime side effect and durable marker persistence can cause repeated execution. Retries after expiry have no replay guarantee. This is a bounded replay cache with a documented crash window.

Worker startup recovers handles from current database ownership/epoch and matching live runsc PIDs before advertising its new incarnation, verified by unit tests and live execution via [the experiment runner](harness/run_personal_soak.py). Cross-Worker recovery of the personal private Git baseline is unsupported.

```bash
python3 harness/run_personal_soak.py soak --duration-minutes 60 \
  --ecs-ssh aegis-ecs --evidence-dir artifacts/personal/soak60
python3 harness/run_personal_soak.py workingset --ecs-ssh aegis-ecs \
  --evidence-dir artifacts/personal/workingset
python3 harness/run_personal_soak.py worker-restart --ecs-ssh aegis-ecs \
  --evidence-dir artifacts/personal/worker-restart
```

See [harness instructions](harness/README.md) for guardrails, evidence format, prerequisites and fault-injection safety. Local checks are `go vet ./...`, `go test -count=1 ./...` and `python3 -m py_compile harness/*.py`. CI also exercises PostgreSQL-backed tests and race checks.

## 3. Historical Dual-Node KVM / A800 Experiments

These experiments used dual-node Alibaba KVM hosts and an A800 80 GB with dual vLLM processes. Their artifacts predate the personal repository-import path. They cover their recorded environment and workloads.

| Historical experiment | Evidence |
| --- | --- |
| Control SIGKILL adoption, 20-cycle state fidelity, cross-node S3 restore, egress fencing and GC crash cuts | [Cloud chaos artifacts](artifacts/chaos/), [full ledger with checksums](docs/evidence-ledger.md#2-alibaba-cloud-dual-node-kvm-artifacts-artifactschaos) |
| 512 MiB RAM / 100 MB workspace tiered restore and 16-sandbox density | [Tiered restore](artifacts/chaos/heavy_load_tiered_breakdown.jsonl), [density](artifacts/chaos/density_16_sandboxes.jsonl) |
| Four-hour multi-tenant soak, 7,009 actors and one transient error | [Raw soak](artifacts/chaos/soak_multitenant_4h.jsonl) |
| PrefixTrie accounting, dual-backend inference, Promote SSE cancellation and mid-stream backend failure | [A800 results](docs/A800_BENCHMARK_RESULTS.md), [raw inference artifacts](artifacts/eval/) |

[Architecture](docs/ARCHITECTURE_V3.md), [design decisions](docs/adr/), [failure postmortems](docs/postmortems/) and [harness integrations](harness/README.md) retain the engineering history. S3 tiering and inference scheduling are available in the broader runtime. Kubernetes, external KV offload, cross-GPU migration and incremental multi-GB checkpoint streaming remain outside this project’s scope.
