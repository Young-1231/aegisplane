# Evidence Ledger (Single Source of Truth)

The historical performance figures, fault-injection claims, and isolation invariants below map to raw, checksummed artifacts from the named Linux cloud and NVIDIA A800 environments. They do not establish results for the personal single-GPU deployment path added in this implementation pass.

## Personal Single-GPU Path Evidence (`artifacts/personal/`)

Verified end-to-end on **Alibaba Cloud ECS (`ecs.u1-c1m4.xlarge`, 4 vCPU / 16 GiB RAM, Ubuntu 24.04 Linux 6.8, 40 GiB `btrfs`, `gVisor runsc release-20250210.0`, PostgreSQL 16)** paired with **1× NVIDIA RTX 4090 24GB (`vLLM`, `Qwen/Qwen3.5-9B` FP8, `--language-model-only`, Triton GDN prefill backend, `qwen3_coder` tool parser, `max_model_len=16384`)** over a persistent reverse SSH tunnel (`127.0.0.1:8000`). Historical dual-node KVM and A800 numbers below remain strictly scoped to their respective environments.

Verify checksums with `for d in lifecycle agent repo-safety gpu-outage; do (cd artifacts/personal/$d && shasum -a 256 -c SHA256SUMS.txt); done`.

| Scenario | Verified Result | Evidence Directory |
| :--- | :--- | :--- |
| **1. `lifecycle`** | All 8 `aegis session` subcommands PASS; 5× real `gVisor runsc` suspend/resume preserving dirty file SHA-256, guest PID, and in-memory Unix-socket nonce; Control `systemctl restart` recovery; guest process-group timeout kill (`SIGTERM→SIGKILL→124`); `destroy --wait` zero leaked btrfs/runsc/checkpoint/ops | `artifacts/personal/lifecycle/` |
| **2. `agent` (`Qwen3.5-9B`)** | Real `aegis run` with `Qwen/Qwen3.5-9B` FP8 autonomously fixed all 3 bugfix repositories (`explicit_false`, `query_pairs`, `jsonl_lines`), exported `change.patch` + `run.json` + `trace.jsonl` without mutating the source repo, and passed clean-copy `git apply` + local `pytest 9.2.0` | `artifacts/personal/agent/` |
| **3. `repo-safety`** | Dirty worktree, spaces, binary file, executable mode, `.env`/oversize skip list; 6/6 hostile archives (`traversal`, `absolute`, `symlink`, `hardlink`, `duplicate`, `oversize >8MiB`) rejected `400/413` with untouched host canary; protected-baseline diff unaffected by guest `.git/HEAD` tampering | `artifacts/personal/repo-safety/` |
| **4. `gpu-outage`** | Mid-flight reverse-tunnel sever: in-flight `/v1/chat/completions` failed `<10s` with `503 backend_unavailable`, new requests got `503` + `Retry-After`, all 6 Control session ops stayed healthy during outage; after tunnel auto-reconnect, Router cleared `Down` and returned `200 OK` in `1.613s` and resumed the same session | `artifacts/personal/gpu-outage/` |
| **5. `perf` (Concurrency, Backpressure & 20-Cycle Soak)** | `C=1/4/6` concurrent full lifecycles `11/11` PASS (`0` leaked sandboxes/btrfs/checkpoints); ECS-local 20-cycle soak (`-gc-interval 5s`) `20/20` PASS (`create+repo` P50 `216.8 ms`, `suspend` P50 `241.3 ms`, `resume` P50 `188.9 ms`, `diff` P50 `27.4 ms`, `destroy --wait` P50 `3.15 s`; `btrfs` `194→194 MiB`, `worker` RSS `22.0→22.6 MiB`, `pg_conns` `6→5`); `Qwen3.5-9B` 10-turn prefix cache `1562.5 ms` cold (`4482` tok) → `1193.4 ms` P50 cached (`4526–4887` tok); 4-way Router burst `1× 200` + `3× 503 (Retry-After: 1)` | `artifacts/personal/perf/` |

---

## 1. Hardware & Software Provenance

| Environment | Exact Specification | Role |
| :--- | :--- | :--- |
| **Alibaba Cloud Dual-Node KVM** | `2 × ecs.g9i.2xlarge` (Intel Xeon 6982P-C 8 vCPU / 32 GiB RAM), Ubuntu 24.04 (`Linux 6.8.0-151-generic`), `100 GiB` NVMe ESSD PL1 native `btrfs`, `gVisor runsc release-20261207.4`, `PostgreSQL 16.16`, S3-compatible `VersityGW v1.12.0`, `Go 1.27.0` | Real `gVisor` + `btrfs` + S3 + PG16 lifecycle, `C1–C5` chaos, tiered heavy-load profiling, multi-tenant noisy-neighbor, 16-sandbox density, `HibernateLoop` |
| **AutoDL NVIDIA A800 80GB** | `1 × NVIDIA A800 80GB PCIe`, dual `vLLM 0.35.0` (`14 GiB` KV each), `Qwen2.5-Coder-7B-Instruct` (`bfloat16`, `--enable-prefix-caching`), upstream Python `ThunderAgent`, `Go 1.27.0` | Real Coding-Agent multi-turn inference ablations (`B0–B3`), `Promote` SSE cancellation (`C6b`), mid-stream `FI-08` crash failover (`C6a`), live `/metrics` & `<tool_call>` pre-wake (`C7`) |

---

## 2. Alibaba Cloud Dual-Node KVM Artifacts (`artifacts/chaos/`)

Verify all checksums with `cd artifacts/chaos && shasum -a 256 -c SHA256SUMS.txt`.

| ID / Claim | Key Verified Result | Artifact File | SHA-256 |
| :--- | :--- | :--- | :--- |
| **Linux 6.8 + PG 16.16 `-race` Suite** | All 7 Go packages (`control`, `core`, `egress`, `objstore`, `router`, `store`, `worker`) PASS with `-race` (`001+002` migrations, `TestPromoteConcurrent32`, real `SO_PEERCRED`) | `artifacts/chaos/linux_pg16_race_tests.log` | `8167fd81791b245ae4f732572c36514e2e7eb7afa1dc99ef991d66b61b723b37` |
| **`C1` Control `SIGKILL` Zero-Rebuild Adoption** | `10/10` rounds `kill -9 control`: `host_pid` unchanged, `runsc_count == 1`, guest `bg.py` PID `10` + in-memory nonce `10/10` match (`790–2591 ms` takeover) | `artifacts/chaos/c1_control_sigkill.jsonl` | `b65e97d3ab22f2e472025832f1e75c3b5864a2287cdbb57fa8ed40fb16efd679` |
| **`C2` 20-Cycle Real `gVisor` Suspend/Restore** | `20/20` four-way fidelity (RAM nonce + dirty file SHA-256 + guest bg PID + UDS); Suspend P50 `72.3 ms` / P95 `73.8 ms`, Restore P50 `100.2 ms` / P95 `105.3 ms` | `artifacts/chaos/c2_gvisor_20cycles.jsonl` | `5007815845d9745a6bb6b012fe22b613e0021f2e31fecff2a71d9d77e4e5cd61` |
| **`C3` Cross-Node S3 `COLD_REMOTE` Failover** | Physical `kill -9 worker-1` + `iptables DROP` on `10.20.1.191` → automatic lease expiry + `epoch 1->2` fence → S3 restore on `10.20.1.192` in `19,119.3 ms` (incl. `15 s` lease TTL); RAM nonce + uncommitted `git diff` + guest `PID 18` preserved; zero split-brain on rejoin | `artifacts/chaos/c3_cross_node_cold_restore.jsonl` | `641f3310e72b1ea9fe4062f2a500553589446af061ae413eff38d6f209e9776a` |
| **`C4` S3 Crash Cuts, 1-Byte Tamper & Dual-Media GC** | Expired `PREPARING` orphan → `GC_DONE` (`active_intact: true`); 1-byte tamper in S3 `checkpoint.tar.zst` hard-rejected (`checksum mismatch`); superseded manifest cleaned on S3 (`s3_objects_remaining: 0`) & local disk → `GC_DONE` | `artifacts/chaos/c4_s3_crash_cuts.jsonl` | `61652052ceeccfd50a9b7aa53f76b95c774b1b6daf4f47f996077a390bb1443f` |
| **`C5a` Zero-Credential Egress & `OPAQUE` Halt** | Live `gVisor` over `/run/aegis/egress.sock`: `169.254.169.254` SSRF `403`; wrong phase `403`; mid-flight `kill -9 egress` → retry returns `409 aegis: opaque side effect ambiguous; halted` (`side_effects_executed == 1`); stale `epoch` `409` | `artifacts/chaos/c5_egress_ambiguous_halt.jsonl` | `4aa1f353db3c6ea775d6f3e0ed502a4f9ee278732136fccef834ed282d5d7221` |
| **`C5b` Auto Egress Self-Heal, Vault Redaction & Tenant Isolation** | Echoed Vault secret scrubbed to `[REDACTED]`; cross-tenant cap rejected `403`; `kill -9 egress` (`16951 -> 17099`) auto-respawned by worker in `125.3 ms` → retry `409` (`side_effect_delta == 1`) | `artifacts/chaos/c5_selfheal_redaction_isolation.jsonl` | `5ee6d565dc2924045005f7a083c0b2d9993789e1e33c4666d2c1a4c79e1d4926` |
| **`C7` Cloud `HibernateLoop` + `/sicp/tool-imminent`** | Low `W_q` stays `HOT_ACTIVE` (`SUPPRESS_QUEUE`); high `W_q` auto-suspends real `gVisor` to `COLD_REMOTE`; `/sicp/tool-imminent` pre-wake restores in `158.8 ms`; `28` Prometheus `aegis_*` series | `artifacts/chaos/c7_hibernate_loop_cloud.jsonl` | `3cfaf334c110869ad24a99d0ff80c60ae16979dd70d9bc82c474e2375631faa8` |
| **Heavy-Load Tiered Breakdown (`16/128/512 MB` RAM × `1/32/100 MB` WS)** | `16MB/1MB`: `89.6` vs `117.6 ms` (`1.31×`); `128MB/32MB`: `126.4` vs `281.0 ms` (`2.22×`); `512MB/100MB` (`521.3 MiB` ckpt): Suspend `1,885.2 ms` (`954 ms` local / `876 ms` S3), `WARM_LOCAL` **`232.0 ms`** vs `COLD_REMOTE` `981.4 ms` (**`4.23×`**); `leaked_remote_* == 0` | `artifacts/chaos/heavy_load_tiered_breakdown.jsonl` | `561e223c3d7d992beaedc6d6002aa1aa64749f45ad08650bd84ef41799106a54` |
| **Multi-Tenant Noisy-Neighbor Isolation** | Attacker fork-bomb capped by `pids.max` (`spawned=99`), 5 GiB memory-bomb `OOMKill` (`exit 137`); victim Exec P50 `18.1 ms -> 17.7 ms` (P95 `19.7 -> 30.8 ms`); cross-tenant `GET/Exec/DELETE` all `404`; post-attack `WARM_LOCAL` restore `79 ms` | `artifacts/chaos/multitenant_noisy_neighbor.jsonl` | `8498916948aa9afa47f19b1bb5b286ae3ac2aafdc5378b3f99462f2a845a74da` |
| **16 Concurrent Live `gVisor` Sandboxes** | 4 tenants × 4 sandboxes: 16-create wall `279.3 ms` (`P50 132.1 ms`), **`13.8 MB/sandbox`** (`220.2 MB` total, `146.6 MB` reclaimed on suspend), 16-Exec P50 `52.3 ms` / P95 `63.1 ms`, 16-Suspend wall `198.4 ms`, 16-`WARM_LOCAL` Restore wall `271.8 ms` (`P95 137.5 ms`) | `artifacts/chaos/density_16_sandboxes.jsonl` | `c913b75b3c0a8870b08b17838cc8d1ff46f71f0c0d9380788aa7a211a194a4ec` |
| **`C8` 4-Hour Multi-Tenant Soak (`14,415.1 s`)** | `7,009` actors (6 tenants, 2× Active-Active Control + 1× Worker + PG16 + S3 + `gVisor`): `638` Personal cycles (`480` warm P50 `90.28 ms` / `158` cold S3 P50 `102.68 ms`, `0` fidelity fails); `1,399` Coding Best-of-4 forks (P50 `321.23 ms`) + promotes (`1.20 ms`) + Vault egress checks (`0` leaks); `15` `kill -9` leader failovers (P50 `252.85 ms`, max `253.36 ms`, `0` split-brain); `11` noisy-neighbor bursts (Exec P50 `13.64 ms`, P99 `44.49 ms`, `0` isolation fails); post-GC `s3_files=0`, `pg_gc_pending=0`, `btrfs_subvols=1`, RSS `21.3/24.1/66.2 MiB`, FDs `11/17/13`, `1` transient egress startup error (`99.99%` success) | `artifacts/chaos/soak_multitenant_4h.jsonl` | `1c05850c0fd661ab32b1df20706f757cc0603d6296b267094e0e37c41d46b211` |
| **W3C `trace_id` Audit Replay** | End-to-end W3C `traceparent` propagated across HTTP → PG `events.trace_id` → `aegis replay` | `artifacts/chaos/aegis_replay_with_trace_id.txt` | `68d72abc8eee9313663505869897f03fe7c56eff02f5355ca0a7bc0b7a26cd0f` |

---

## 3. NVIDIA A800 80GB Real Coding-Agent Artifacts (`artifacts/eval/`)

Verify all checksums with `cd artifacts/eval && shasum -a 256 -c SHA256SUMS.txt`.

| ID / Claim | Key Verified Result | Artifact File | SHA-256 |
| :--- | :--- | :--- | :--- |
| **Eval 1A/1B Cold-APC Fair Coding-Agent Ablations (`B0–B3`)** | Eval 1A (`8×8=64`, `max_tokens=256`, `8,192`-block budget): `B3` eliminates **`134 -> 0`** false `429` retries vs `B2` at matched GPU decode speed (`~1,280 tok/s`). Eval 1B (`4×8=32`, dual `vLLM 0.35.0`): `B3` `8.61 s` (**`1.80×`** faster than Dual-RR `15.51 s`; edges upstream Python `ThunderAgent` `8.71 s`, Fanout TTFT P95 `930.3` vs `1,006.0 ms`) | `artifacts/eval/ablation_real_coding_traces.jsonl` | `e0e4f55a2217016286ff11dc0d38f83f85edc3c6fe31db4c899adeaa4014e405` |
| **`C6a` Mid-Stream `FI-08` & `C6b` Best-of-4 `Promote` Abort** | `C6b` (`max_tokens=512`): `3/3` losers cancelled in **`<= 2.72 ms`** at `32–33` tokens, saving **`1,439` tokens (`93.7%`)**, winner `512/512` uninterrupted. `C6a`: physical `SIGKILL vLLM-0` with `8/8` active streams (`10–11` tokens streamed) → `8/8` logical-step recovered on `vLLM-1`, `8/8` post-kill wave `0` errors | `artifacts/eval/c6_midstream_fi08_and_promote_abort.jsonl` | `e9d64325547fc152acf5a469c6d82458b2484d224873ca9b4a532446a65695d6` |
| **`C7` Live `vLLM 0.35.0 /metrics` & `<tool_call>` Pre-Wake** | Live `/sicp/queue-telemetry` (`peak_running=40`, `raw_vllm_queue_count=53.0`); real `Qwen2.5-Coder` `<tool_call>` emission fired `POST /sicp/tool-imminent` (`tool_imminent_fired: true`) | `artifacts/eval/c7_real_vllm_hibernate_loop.jsonl` | `8da60a4abcc70776b05e59cd2b303c14a3832cf543863a854c65d478435084d6` |

---

## 4. Honest Limitations & Explicit Non-Goals
1. **Multi-GB cold restore scaling**: Full-tarball S3 `COLD_REMOTE` scales linearly (`~1.9 s` suspend / `~1.0 s` cold restore at `512 MB` RAM + `100 MB` workspace). Multi-GB working sets require incremental `btrfs send -p` + lazy page restore (`userfaultfd`), not yet implemented.
2. **Disk-space quota isolation**: CPU, memory (`OOMKill`), and PIDs (`pids.max`) are cgroup-v2 enforced; per-tenant `btrfs qgroup` disk quota enforcement is not enabled.
3. **Control leader election & failover testing**: Stateless HTTP control replicas run Active-Active while background loops (`Reconciler`, `GCWorker`, `HibernateLoop`) elect a single leader via PostgreSQL session advisory locks (`pg_try_advisory_lock`). Verified in unit/PG tests (`TestLeaderElectorMutualExclusionAndFailover`, `TestRunWithAdvisoryLeaderPG`) and live on cloud in `C8` across `15` `kill -9` leader failovers (`P50 252.85 ms`, max `253.36 ms`, `0` split-brain).
4. **Logical KV accounting vs physical HBM**: Router PrefixTrie prevents false admission throttling (`134 -> 0`) on logical quotas; vLLM retains exclusive ownership of physical HBM block eviction. External `LMCache` offloading is out of scope (`0.4.x` vs `vLLM 0.35.0` ABI mismatch).
5. **Vault storage & redaction scope**: Vault secrets live in a host-side `0600` config file (not an external KMS); response redaction scrubs response bodies (chunk-boundary streaming window) and headers across raw, Base64 (std/raw/URL), and URL-escaped variants, while arbitrary custom transformations (e.g., encrypted or double-encoded payloads) remain out of scope.
