# AegisPlane

[![CI](https://github.com/Young-1231/aegisplane/actions/workflows/ci.yml/badge.svg)](https://github.com/Young-1231/aegisplane/actions/workflows/ci.yml)
[![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![Runtime](https://img.shields.io/badge/Runtime-gVisor%20%2B%20btrfs%20%2B%20PG16-1d4ed8)](docs/ARCHITECTURE_V3.md)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**Durable, zero-credential Coding Agent sandbox runtime in Go (`gVisor` + `btrfs` + `PostgreSQL 16` + Host-UDS Vault Egress).**

AegisPlane separates agent execution from ephemeral container lifecycles: every coding session runs inside a networkless `gVisor` sandbox backed by a copy-on-write `btrfs` subvolume, persists authoritative FSM and epoch state in PostgreSQL 16, checkpoints RAM + filesystem state across local NVMe and S3, and mediates all external side effects through a host-side Unix-domain-socket Vault proxy with `AMBIGUOUS_HALT` protection.

> **Scope Boundary — Companion Inference Data Plane**: The built-in `aegis -mode=router` single-GPU chat forwarder is retained strictly as a lightweight harness connector for single-node personal deployments. Multi-replica KV-cache-aware L7 inference routing, prefix affinity scheduling, and SSE failover have evolved independently in **[`Young-1231/llm-kv-aware-gateway`](https://github.com/Young-1231/llm-kv-aware-gateway)**, forming a zero-overlap dual-core stack:
> - **`llm-kv-aware-gateway`**: L7 inference data-plane gateway (prefix-aware routing, multi-replica vLLM scheduling, SSE resilience)
> - **`aegisplane`** *(this repo)*: Durable agent sandbox runtime (execution isolation, CoW storage, checkpoint/restore, zero-credential egress)

---

## At a Glance

| Dimension | Summary |
| :--- | :--- |
| **Core Problem** | Long-lived coding agents need crash-safe pause/resume, fast speculative branching, and zero-secret execution without paying the operational tax of Kubernetes CRDs, etcd, NATS, or Firecracker fleet management. |
| **Three Orthogonal Planes** | **1. Durable Control Plane** (PG16 5-table FSM + `FOR NO KEY UPDATE` epoch fencing + singleflight wake + 3-tier hysteresis) · **2. Execution & CoW Storage Plane** (`runsc --network=none --host-uds=open` + `btrfs` depth-1 fork + 5-step Drain Barrier) · **3. Zero-Credential Egress Plane** (per-sandbox UDS `0700` + `SO_PEERCRED` + Phase gate + Vault injection/redaction + `OPAQUE` `AMBIGUOUS_HALT`). |
| **Empirical Validation** | Verified across two isolated Linux testbeds with SHA-256-indexed raw JSONL logs: **Single-Node ECS (`a4ad502` clean provenance)** `60-min soak` (`30/30` cycles, `0` errors, flat `~21 MiB` RSS & `39.32 GiB` btrfs), `64/256/512 MiB` working-set curve (`9/9` PASS), live `aegis-worker` restart; and **Dual-Node Alibaba Cloud KVM Chaos Suite** (`C1–C8`, `4.23×` `WARM_LOCAL` vs `COLD_REMOTE` restore at `512 MiB`, `13.8 MB/sandbox` at 16 concurrent sandboxes, `4h` multi-tenant soak across `7,009` actors & `15` leader `kill -9` failovers). |
| **Deliberate Boundaries** | Exactly 2 Go interfaces in `internal/` (`SandboxDriver`, `InferenceBackend`, enforced in CI). No Kubernetes, etcd, NATS, gRPC, `userfaultfd` live CoW, or multi-GB incremental checkpoint streaming. |

---

## System Architecture

```mermaid
flowchart TB
    Client["CLI / Agent Harness\n(aegis session · aegis run · MCP)"] -->|"HTTP + W3C traceparent"| CP

    subgraph CONTROL["1. Durable Control Plane (aegis -mode=control + PostgreSQL 16)"]
        CP["Stateless Active-Active Control\nSingleflight Wake · Advisory Leader Election\n3-Tier Hysteresis: HOT_ACTIVE / WARM_LOCAL / COLD_REMOTE\nLeaf-Up Async GC Worker"]
        PG[("PostgreSQL 16 — 5 Authoritative Tables\nactors (FOR NO KEY UPDATE epoch fence)\nfork_groups (atomic Promote CAS)\nmanifests (ON DELETE RESTRICT)\nevents (W3C trace_id replay log)\nintents (PURE / IDEMPOTENT / OPAQUE)")]
        CP <-->|"Commit-Before-Act ACID Txns"| PG
    end

    subgraph EXEC["2. Execution & CoW Storage Plane (aegis -mode=worker, Linux)"]
        WRK["Worker Supervisor & RunscDriver\n5-Step Drain Barrier:\n1. Drain UDS -> 2. runsc pause -> 3. syncfs + SHA-256\n4. btrfs snapshot -r -> 5. runsc checkpoint --direct"]
        GV["gVisor Sandbox (runsc)\n--network=none --host-uds=open\ncgroupv2: cpu / memory / pids.max\nPID 1 aegis-init (preserves bg jobs)"]
        BTRFS[("btrfs CoW Subvolumes\nDepth-1 Fork (max 8 branches)\nPrivate Protected Git Baseline")]
        S3[("S3 Object Store\nCOLD_REMOTE bundles\nSHA-256 tamper verification")]
        WRK -->|"Start / Exec / Suspend / Restore / Fork"| GV
        WRK <--> BTRFS
        WRK <-->|"Tiered Spill / Cross-Node Restore"| S3
    end

    subgraph EGRESS["3. Zero-Credential Egress Plane (aegis -mode=egress)"]
        EG["Per-Sandbox Host UDS (0700 + SO_PEERCRED)\nFixed-Binary 5-Tuple X-Aegis-Cap\nPhase Gate: SETUP / READ / EXECUTE / COMMIT\nStrip Auth/Cookie -> Allowlist Vault Inject & Redact\nOPAQUE Retry Crash -> 409 AMBIGUOUS_HALT"]
    end

    subgraph CONN["Lightweight Local Harness Connector (Optional)"]
        RT["Single-Slot Chat Forwarder\n(Multi-replica KV routing -> llm-kv-aware-gateway)"]
    end

    CP -->|"Epoch-Fenced Worker RPCs"| WRK
    GV -->|"Host UDS Only (0 Net, 0 Secrets)"| EG
    EG <-->|"Sync FOR NO KEY UPDATE Fence + Intent Ledger"| PG
    Client -.->|"Single-GPU Personal Profile"| RT
```

### Key Architectural Invariants

1. **Single Synchronous Fencing Path**: Every state transition and outbound egress check locks the owning row via `SELECT ... FROM actors WHERE tenant_id = $1 AND actor_uid = $2 FOR NO KEY UPDATE`, eliminating stale-epoch split-brain without local TTL lock caches or a second consensus layer.
2. **Tear-Free 5-Step Drain Barrier**: Before `runsc checkpoint --direct`, the worker drains active UDS connections to zero, executes `runsc pause` to freeze guest page mutations, invokes `syncfs(2)` and computes a deterministic workspace SHA-256, takes a read-only `btrfs subvolume snapshot -r`, and only then writes the memory checkpoint.
3. **Structural Zero-Credential Isolation**: Sandboxes run with `--network=none` and hold zero API keys. Outbound requests traverse a per-sandbox `0700` host UDS verified via `SO_PEERCRED` and a fixed-binary 5-tuple HMAC capability (`X-Aegis-Cap`). `aegis -mode=egress` strips client `Authorization`/`Cookie` headers, injects secrets from host-side `{{VAULT:...}}` bindings on allowlisted `(host, header)` pairs, scrubs echoed secrets from responses, and halts ambiguous `OPAQUE` retries (`409 AMBIGUOUS_HALT`) rather than replaying non-idempotent side effects.
4. **Database-Enforced Storage Integrity**: `manifests.parent_manifest_id` and `actors.active_manifest_id` use `ON DELETE RESTRICT` with `depth BETWEEN 0 AND 1`, allowing an offline leaf-up GC worker to reclaim `btrfs` subvolumes and S3 objects safely without drifting application-level reference counters.

---

## Motivation & Industry Positioning

AegisPlane adopts proven correctness primitives from production agent platforms while cutting distributed infrastructure that yields zero benefit below multi-hundred-node scale. Full design rationale is recorded in [`docs/ARCHITECTURE_V3.md`](docs/ARCHITECTURE_V3.md) and [`docs/adr/`](docs/adr/).

| Reference System | Core Engineering Principle Adopted | Concrete Realization in AegisPlane | Explicitly Rejected Complexity |
| :--- | :--- | :--- | :--- |
| **Anthropic Managed Agents** | Session/sandbox separation; zero-credential `gVisor` + host Vault egress proxy | `events` as single audit log; `runsc --network=none --host-uds=open`; external `aegis -mode=egress` Vault injection & streaming redaction | Regex secret scanners over `pages.img` (structural zero-credential beats probabilistic scanning) |
| **OpenAI Codex Cloud** | Strict setup vs execution network phase isolation | Monotonic phase gate (`SETUP` / `READ` / `EXECUTE` / `COMMIT`) bound inside `X-Aegis-Cap` | Unrestricted guest egress or passthrough guest `Authorization`/`Cookie` headers |
| **Stripe Minions** | Deterministic control transitions interleaving probabilistic LLM turns; strict side-effect auditing | Deterministic Go FSM for `Promote`, 5-step Drain Barrier, `PURE`/`IDEMPOTENT`/`OPAQUE` intent ledger, and `409 AMBIGUOUS_HALT` | Delegating side-effect arbitration to LLM prompts or in-guest SDK hooks |
| **Ramp Inspect** | Durable actor control plane, pre-warmed filesystem snapshots, deterministic audit replay | PG16 5-table FSM + `btrfs` CoW subvolume snapshots + `aegis replay` CLI over `events` and `trace_id` | Secondary presentation event stores that drift from control-plane state |
| **Modal / E2B / OpenSandbox** | Snapshot-first restore, cost-aware hibernation, minimal sandbox driver surface | 3-tier hysteresis (`HOT_ACTIVE` / `WARM_LOCAL` / `COLD_REMOTE`); 5-method `SandboxDriver` interface | Firecracker KVM fleet management and `userfaultfd` live page-fault CoW |
| **DBOS / Restate** | Single-writer PostgreSQL row-lock fencing and idempotent phase-2 commit | Exclusive `FOR NO KEY UPDATE` fencing path + idempotent Phase-2 manifest commit + single-statement CAS `Promote` | L0 local TTL fence caches or multi-write CTEs mutating the same row |

---

## Empirical Validation

Evidence is strictly separated by hardware environment and build provenance. Raw logs and checksums live under `artifacts/` and are audited in [`docs/evidence-ledger.md`](docs/evidence-ledger.md).

### 1. Personal Single-Node ECS (`a4ad502` Clean Provenance)

*Hardware: 1× Alibaba Cloud ECS (`ecs.u1-c1m4.xlarge`, 4 vCPU / 16 GiB RAM, Ubuntu 24.04 Linux 6.8, 40 GiB `btrfs`, `runsc`, PostgreSQL 16) + 1× RTX 4090 24 GB serving `Qwen/Qwen3.5-9B` FP8 over reverse SSH loopback.*

![60-Minute Clean-Provenance Soak Stability](docs/charts/soak60_stability.svg)

| Verification Run | Key Observed Result | Raw Artifact |
| :--- | :--- | :--- |
| **60-Minute Soak (`soak60`)** | Clean commit `a4ad502` (`git_dirty: false`), default 1m GC & 15m `-ops-retention`: **`30/30`** full `create→exec nonce→suspend→resume→diff→destroy` cycles, **`6/6`** forwarded `Qwen3.5-9B` checks, **`0`** failures across `121` telemetry samples (`2,301` raw records); operation markers bounded **`24 → 39 → 22`** (`0` expired); `btrfs` free flat at **`39.32 GiB`** (`Δ 0.00 GiB`); RSS flat (`Worker 21.4→21.9`, `Control 20.8→21.3`, `Router 20.3→20.5 MiB`); `0` leaked workspaces/checkpoints/runsc. | [`artifacts/personal/soak60/`](artifacts/personal/soak60/) |
| **Working-Set Curve (`64 / 256 / 512 MiB`)** | Fixed-repo checkpoint/restore across 64, 256, and 512 MiB touched guest RAM (3 cycles/point, **`9/9` PASS**): median suspend/restore **`1,131.3 / 1,062.4 ms`** (`1.87 MB` ckpt), **`1,500.5 / 1,398.3 ms`** (`2.31 MB`), **`2,605.6 / 2,293.2 ms`** (`2.90 MB`); zero residual sandboxes or snapshots. | [`artifacts/personal/workingset/`](artifacts/personal/workingset/) |
| **Live `aegis-worker` Restart** | `systemctl restart aegis-worker` mid-session; Worker rehydrated persisted ownership/epoch and live `runsc` handle before serving; same session completed `exec`, `diff`, `suspend` (`790.5 ms`), `resume` (`776.8 ms`), and `destroy` with zero state loss. | [`artifacts/personal/worker-restart/`](artifacts/personal/worker-restart/) |
| **Lifecycle & State Fidelity** | 5 consecutive `runsc` suspend/resume cycles preserving guest PID, in-memory socket nonce, and dirty-file SHA-256; Control restart adoption and process-group exec timeout verified. | [`artifacts/personal/lifecycle/`](artifacts/personal/lifecycle/) |
| **Repository Safety** | Oversized files skipped, hostile archives (traversal/symlinks) rejected, binary/mode diffs exported cleanly, and guest `.git/HEAD` tampering left the private-baseline diff intact. | [`artifacts/personal/repo-safety/`](artifacts/personal/repo-safety/) |
| **GPU / Tunnel Outage** | In-flight inference failed cleanly, excess requests returned `503` with `Retry-After`, sandbox session operations continued uninterrupted, and inference recovered after tunnel restoration. | [`artifacts/personal/gpu-outage/`](artifacts/personal/gpu-outage/) |
| **End-to-End Agent Loop** | 3 real coding repair tasks (`explicit_false`, `query_pairs`, `jsonl_lines`) completed model/tool loops and passed clean-copy `git apply` + `pytest` verification. | [`artifacts/personal/agent/`](artifacts/personal/agent/) |

### 2. Dual-Node Alibaba Cloud KVM Chaos Suite (`artifacts/chaos/`)

*Hardware: `2 × ecs.g9i.2xlarge` (8 vCPU / 32 GiB RAM, Ubuntu 24.04 Linux `6.8.0-151-generic`, 100 GiB NVMe ESSD PL1 native `btrfs`, `gVisor runsc release-20261207.4`, PostgreSQL `16.16`, `VersityGW v1.12.0` S3, `Go 1.27.0`).*

![Checkpoint / Restore Scaling & Storage Tiering](docs/charts/checkpoint_working_set_and_tiering.svg)

| Chaos / Scale Scenario | Verified Result | Raw Artifact |
| :--- | :--- | :--- |
| **`C1` Control `SIGKILL` Takeover** | **`10/10`** rounds of `kill -9 control`: `host_pid` unchanged, `runsc_count == 1`, guest `bg.py` PID `10` + in-memory nonce preserved with zero sandbox rebuild (`790–2,591 ms` takeover). | [`c1_control_sigkill.jsonl`](artifacts/chaos/c1_control_sigkill.jsonl) |
| **`C2` 20-Cycle `gVisor` Suspend/Restore** | **`20/20`** four-way state fidelity (RAM nonce + dirty file SHA-256 + guest PID + UDS); Suspend **P50 `72.3 ms`** / P95 `73.8 ms`, Restore **P50 `100.2 ms`** / P95 `105.3 ms`. | [`c2_gvisor_20cycles.jsonl`](artifacts/chaos/c2_gvisor_20cycles.jsonl) |
| **`C3` Cross-Node S3 Cold Restore** | Physical `kill -9 worker-1` + `iptables DROP` → lease expiry + `epoch 1→2` fence → `COLD_REMOTE` S3 restore on `worker-2` (`19,119.3 ms` incl. `15 s` lease TTL); RAM nonce, uncommitted `git diff`, and guest `PID 18` preserved; zero split-brain on rejoin. | [`c3_cross_node_cold_restore.jsonl`](artifacts/chaos/c3_cross_node_cold_restore.jsonl) |
| **`C4` S3 Crash Cuts & Tamper Check** | Expired `PREPARING` orphan reclaimed to `GC_DONE` without harming active manifest; 1-byte tamper in S3 `checkpoint.tar.zst` hard-rejected (`checksum mismatch`); superseded S3 objects reclaimed (`0` remaining). | [`c4_s3_crash_cuts.jsonl`](artifacts/chaos/c4_s3_crash_cuts.jsonl) |
| **`C5a/b` Zero-Credential Egress & Self-Heal** | `169.254.169.254` SSRF `403`; wrong-phase `403`; cross-tenant cap `403`; echoed Vault secret scrubbed to `[REDACTED]`; mid-flight `kill -9 egress` auto-respawned by worker in **`125.3 ms`** and retry halted with **`409 AMBIGUOUS_HALT`** (`side_effects_executed == 1`). | [`c5_egress_ambiguous_halt.jsonl`](artifacts/chaos/c5_egress_ambiguous_halt.jsonl), [`c5_selfheal_redaction_isolation.jsonl`](artifacts/chaos/c5_selfheal_redaction_isolation.jsonl) |
| **Tiered Restore (`WARM_LOCAL` vs `COLD_REMOTE`)** | At `512 MB` RAM / `100 MB` workspace (`546.6 MB` bundle): `WARM_LOCAL` NVMe restores in **`232.0 ms`** vs `COLD_REMOTE` S3 **`981.4 ms`** (**`4.23×` speedup**); `1.31×` at `16 MB`, `2.22×` at `128 MB`; `0` leaked remote subvolumes/checkpoints. | [`heavy_load_tiered_breakdown.jsonl`](artifacts/chaos/heavy_load_tiered_breakdown.jsonl) |
| **16 Concurrent Live `gVisor` Sandboxes** | 4 tenants × 4 sandboxes: **`13.8 MB/sandbox`** (`220.2 MB` total, `146.6 MB` reclaimed on suspend), 16-create wall `279.3 ms` (P50 `132.1 ms`), 16-Exec P50 `52.3 ms`, 16-Suspend `198.4 ms`, 16-Restore `271.8 ms`. | [`density_16_sandboxes.jsonl`](artifacts/chaos/density_16_sandboxes.jsonl) |
| **Noisy-Neighbor cgroupv2 Isolation** | Attacker fork-bomb capped at `pids.max` (`spawned=99`) and 5 GiB memory-bomb `OOMKill` (`exit 137`) while victim Exec P50 stayed `18.1 → 17.7 ms` and cross-tenant APIs returned `404`. | [`multitenant_noisy_neighbor.jsonl`](artifacts/chaos/multitenant_noisy_neighbor.jsonl) |
| **`C8` 4-Hour Multi-Tenant Soak** | `14,415.1 s`, **`7,009` actors** across 6 tenants (`2×` Active-Active Control + Worker + PG16 + S3 + `gVisor`): `638` suspend/restore cycles (`0` fidelity fails), `1,399` Best-of-4 forks + promotes (`1.20 ms` P50), **`15` leader `kill -9` failovers** (P50 `252.85 ms`, `0` split-brain), `0` S3/PG leaks (`1` transient egress startup error, `99.99%` success). | [`soak_multitenant_4h.jsonl`](artifacts/chaos/soak_multitenant_4h.jsonl) |

*Historical dual-vLLM A800 PrefixTrie routing and SSE failover ablation records remain archived in [`docs/A800_BENCHMARK_RESULTS.md`](docs/A800_BENCHMARK_RESULTS.md) and [`artifacts/eval/`](artifacts/eval/); active multi-replica inference routing work continues in [`llm-kv-aware-gateway`](https://github.com/Young-1231/llm-kv-aware-gateway).*

---

## Real Linux / gVisor Defects Found & Fixed

Bring-up and chaos testing on real Linux 6.8 + `gVisor` + `btrfs` uncovered seven non-obvious kernel/runtime defects, each documented as a standalone postmortem:

| # | Incident | Root Cause | Structural Fix |
| :--- | :--- | :--- | :--- |
| [001](docs/postmortems/001-runsc-detach-pipe-hang.md) | `runsc run --detach` hung until 30s deadline | Go `Cmd.CombinedOutput()` pipe write-ends inherited by detached `runsc-sandbox`/`runsc-gofer` daemons (FD `254/255`), blocking EOF | Added `commandDetached` routing stdout/stderr to temp regular files in `internal/worker/driver_linux.go` |
| [002](docs/postmortems/002-foreground-reconciler-lock-race.md) | Spurious `409 Conflict` on sequential `C2` cycle 7/20 | Foreground HTTP handlers collided with the 2s Reconciler tick's ~10 ms `pg_try_advisory_xact_lock` window | Added bounded `25 ms`-retry `withActorLock` (2s cap) for foreground handlers while keeping Reconciler non-blocking |
| [003](docs/postmortems/003-s3-unpack-uid-clobber.md) | `EACCES` on `/workspace` after cross-node S3 restore | Host-root `UnpackTarZst` restored mode bits without `os.Chown`, clobbering guest `uid=1000` ownership to `0:0` | Preserved tar `hdr.Uid`/`hdr.Gid` via `os.Chown` when `os.Geteuid() == 0` in `internal/objstore/bundle.go` |
| [004](docs/postmortems/004-gvisor-originexec-restore-sigkill.md) | Background daemons vanished on `runsc restore` | gVisor sentry (`runsc/boot/restore.go`) unconditionally sends `SIGKILL` to `OriginExec` thread groups on restore | Upgraded container PID 1 (`/sbin/aegis-init` under `tini -g`) to spawn long-lived jobs as `OriginUnknown` children |
| [005](docs/postmortems/005-orphan-egress-and-remote-subvol-leak.md) | Orphaned egress UDS `EADDRINUSE` & S3 `remote-*` leaks | Egress child lacked `Pdeathsig` and supervision; S3 restore bypassed warm local `btrfs` and omitted staging cleanup | Set `Pdeathsig: SIGKILL`, added `desiredEgress` auto-respawn (`125.3 ms`), `WARM_LOCAL` fast path, and `defer` staging cleanup |
| [006](docs/postmortems/006-gvisor-cgroupv2-shared-slice-ebusy.md) | `runsc delete` failed with `EBUSY` under concurrency | First container created `/sys/fs/cgroup/aegis.slice` and claimed ownership (`c.Own`), attempting `rmdir` while siblings lived | Pre-created `/sys/fs/cgroup/aegis.slice` with `+cpu +memory +pids` in `ensureCgroupSlice()` before spawning containers |
| [007](docs/postmortems/007-longrun-btrfs-and-manifest-gc-leak.md) | Monotonic `btrfs` subvolume & S3 manifest leak (288 subvols / 90s) | `Destroy()` left live workspace subvols; `TERMINATED` actors retained `active_manifest_id`; GC never swept superseded `COMMITTED` rows | Deleted workspace subvols in `Destroy()`, cleared `active_manifest_id` on termination, added `SweepUnreferencedCommitted` |

---

## Quick Start

### Build & Local Verification

```bash
go build -o bin/aegis ./cmd/aegis
go vet ./...
go test -count=1 ./...
python3 -m py_compile harness/*.py scripts/plot_charts.py
```

Verify raw evidence checksums and regenerate SVG charts from raw JSON/JSONL artifacts:

```bash
(cd artifacts/chaos && shasum -a 256 -c SHA256SUMS.txt)
(cd artifacts/personal/soak60 && shasum -a 256 -c SHA256SUMS.txt)
python3 scripts/plot_charts.py
```

### Personal Session CLI & Agent Loop

Follow [`deploy/personal/README.md`](deploy/personal/README.md) for service flags, single-GPU model profile, and SSH loopback forwarding, then export `AEGIS_CONTROL_URL`, `AEGIS_ROUTER_URL`, and `AEGIS_TENANT`:

```bash
aegis session create --repo ./myrepo --json
aegis session exec <actor-uid> --timeout 10s -- python3 -m pytest -q
aegis session suspend <actor-uid>
aegis session resume <actor-uid>
aegis session diff <actor-uid> > change.patch
aegis session destroy <actor-uid> --wait

# Autonomous repair loop (source checkout untouched; writes change.patch, run.json, trace.jsonl)
aegis run --repo ./myrepo --task 'Fix the configuration merge bug' \
  --verify 'python3 -m pytest -q'
```

### Reproducible Soak & Fault-Injection Harness

See [`harness/README.md`](harness/README.md) for prerequisites and guardrails:

```bash
python3 harness/run_personal_soak.py soak --duration-minutes 60 \
  --ecs-ssh aegis-ecs --evidence-dir artifacts/personal/soak60
python3 harness/run_personal_soak.py workingset --ecs-ssh aegis-ecs \
  --evidence-dir artifacts/personal/workingset
python3 harness/run_personal_soak.py worker-restart --ecs-ssh aegis-ecs \
  --evidence-dir artifacts/personal/worker-restart
```

---

## Documentation Index

- [`docs/ARCHITECTURE_V3.md`](docs/ARCHITECTURE_V3.md) — Frozen dual-node KVM architecture specification (FSM, locking, 5-step Drain Barrier, hysteresis cost model).
- [`docs/evidence-ledger.md`](docs/evidence-ledger.md) — Full SHA-256-indexed evidence ledger separating personal single-node, dual-node KVM, and historical A800 experiments.
- [`docs/adr/`](docs/adr/) — Architectural Decision Records (`001` gVisor+btrfs tiering, `002` PG stateless control & fencing, `003` zero-credential egress & `AMBIGUOUS_HALT`, `004` tree-aware KV accounting).
- [`docs/postmortems/`](docs/postmortems/) — Seven real Linux 6.8 / `gVisor` / `btrfs` / PG16 failure analyses.
- [`deploy/personal/README.md`](deploy/personal/README.md) & [`harness/README.md`](harness/README.md) — Deployment runbooks, MCP/harness integration, and soak runner guardrails.

---

## Known Limitations & Provenance Notes

Every known operational boundary and artifact provenance gap is tracked explicitly in [`docs/evidence-ledger.md`](docs/evidence-ledger.md):

1. **Personal Single-Node Trust & Resource Boundary**: The personal ECS profile serves a single trusted owner over SSH loopback (`2 GiB` RAM, `1 vCPU`, `128 PIDs` per sandbox; `2 GiB` free-disk floor; repo archive caps `64 MiB` total / `8 MiB` per file / `10,000` entries). Per-session `btrfs qgroup` disk quotas are not enabled. `--verify` runs inside the mutable guest workspace; clean-copy patch application and pytest live in the external acceptance harness, and local `trace.jsonl` artifacts may contain sensitive repository content.
2. **Earlier Forwarded Soak Failure (`1/20`) Superseded by Clean `soak60` (`30/30`)**: The initial remote SSH-forwarded soak in [`artifacts/personal/perf/`](artifacts/personal/perf/) completed `1/20` (`19` failures after an unowned SSH forward dropped on cycle 2), and an accompanying local `20/20` run exists only as an unverified summary. The root causes (unowned SSH tunnel lifecycle and unbounded marker retention) were fixed and re-verified on clean commit `a4ad502` in [`artifacts/personal/soak60/`](artifacts/personal/soak60/) (`30/30` cycles, `6/6` model checks, `0/121` tunnel errors).
3. **Bounded Replay Cache & Crash Window**: Worker RPC operation markers retain successful responses for a default 15 minutes (`-ops-retention`) with 1-minute GC sweeps (`snapshots` markers also reap on manifest deletion or idle permanent destruction). Duplicate in-flight operation IDs share one execution, but a crash between a runtime side effect and durable marker write can repeat that side effect, and retries after TTL expiry carry no replay guarantee; Control epoch/incarnation fencing remains authoritative.
4. **Historical Provenance Gaps**: The four earliest personal acceptance `run.json` records report Git HEAD `9ce23a0` (predating personal-profile commits) without dirty-source, deployed-binary, or model-revision hashes. `worker-restart` and `workingset` ran on dirty `ae4031b` working trees (diff SHA-256 recorded, full patch not stored) with the same deployed binary SHA-256 (`0152fe90...`) as clean `soak60` (`a4ad502`, `git_dirty: false`); `go version -m` omitted a VCS revision and the served GPU model revision was not pinned.
5. **Cross-Worker Private Git Baseline Migration**: Protected Git baselines for personal sessions reside only on the owning Worker; migrating an imported personal repository baseline across Workers is unsupported (historical `C3` cross-node S3 failover predates personal repository import).
6. **Multi-GB Cold Restore Scaling**: Full-tarball S3 `COLD_REMOTE` scales linearly with checkpoint size (`~1.9 s` suspend / `~981 ms` cold restore at `512 MB` RAM + `100 MB` workspace). Multi-GB working sets would require incremental `btrfs send -p` and lazy `userfaultfd` page streaming, which remain outside scope.
