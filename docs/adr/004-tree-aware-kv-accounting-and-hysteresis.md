# ADR-004: Tree-Aware PrefixTrie KV Accounting, `Promote` SSE Abort, and `W_q`-Driven Hysteresis

## Status
Accepted (verified on NVIDIA A800 80GB PCIe with dual `vLLM 0.35.0` + Alibaba Cloud KVM `HibernateLoop`).

## Context
Coding Agents executing Best-of-N parallel branches (`8×` sibling branches sharing a `~3.8k–12k` token repository context) stress inference gateways in three distinct ways:
1. **Flat admission over-counting**: Treating each branch as an independent KV allocation over-counts the shared prefix by `~4.5×` under tight logical KV budgets, triggering false `429` admission rejections even when vLLM's Automatic Prefix Caching (APC) shares those physical blocks.
2. **Wasted GPU decode on losing branches**: Once one branch passes tests (`Promote`), continuing to stream hundreds of decode tokens on the `N-1` losing branches burns GPU bandwidth.
3. **Naive idle-timeout hibernation**: Suspending sandboxes purely on wall-clock idle time ignores inference queue latency (`W_q`): suspending while `W_q` is low adds unnecessary cold-start jitter, while holding sandboxes hot during heavy GPU queueing wastes host RAM.

## Decision
1. **16-token PrefixTrie logical KV accounting (`-tree-aware=true`)**: Deduplicate shared prefix blocks across sibling branches in the Go router's admission ledger (`internal/router/prefix_trie.go`) and propagate `HMAC(tenant_secret, lineage_root_id)` as `cache_salt` for tenant-isolated vLLM APC affinity.
2. **Real-time `Promote` SSE cancellation**: On `POST /v1/actors/{id}/promote`, Control notifies Router (`POST /sicp/cancel-group`) to cancel the Go request `context.Context` of all losing sibling streams immediately, closing upstream vLLM HTTP connections so vLLM aborts their decode slots.
3. **`W_q`-driven hysteresis hibernation + `<tool_call>` pre-wake**:
   - Router continuously scrapes `vLLM /metrics` (`vllm:request_queue_time_seconds`, `vllm:num_requests_running/waiting`, `vllm:kv_cache_usage_perc`) and exposes `/sicp/queue-telemetry`.
   - Control's `HibernateLoop` suppresses suspension when `W_q` and cluster utilization are low (`SUPPRESS_QUEUE`), and triggers real `gVisor` checkpoint + S3 upload when queueing pressure is high.
   - During SSE forwarding (`internal/core/seams.go`), Router scans incrementally for `<tool_call>` / `tool_calls` markers and fires an async `POST /sicp/tool-imminent` pre-wake so Control restores the sandbox in parallel with the remaining tool-argument decode.

## Alternatives Considered
- **Python proxy (`ThunderAgent`)**: Works well for lineage affinity, but lacks Go control-plane integration, tree-aware shared-prefix deduplication under tight budgets, `Promote`-coupled stream abort, and `<tool_call>` pre-wake.
- **Claiming external router can pin vLLM physical HBM blocks**: Explicitly rejected. vLLM owns physical HBM block eviction internally; the router accounts for **logical admission reservation**, not physical GPU HBM pinning.

## Measured Results & Honest Boundaries
Verified under 100% cold-APC fair per-mode salting on NVIDIA A800 80GB (`artifacts/eval/`):
- **Constrained KV budget (`8,192` blocks, `8×8=64` real Coding-Agent traces, `max_tokens=256`)**: `B3 (-tree-aware=true)` eliminates **`134 -> 0` false `429` rejections** compared to `B2 (-tree-aware=false)` while matching physical GPU decode throughput (`~1,280 tok/s`, wall `11.76 s` vs `11.81 s`).
- **Dual-backend (`4×8=32`, `max_tokens=256`)**: `B3` achieves **`1.80×`** faster completion than Dual Round-Robin (`8.61 s` vs `15.51 s`, E2E P95 `4,596.8 ms` vs `7,991.1 ms`) and matches/edges unmodified upstream Python `ThunderAgent` (`8.71 s`, fanout TTFT P95 `930.3 ms` vs `1,006.0 ms`).
- **Best-of-4 `Promote` abort (`max_tokens=512`)**: All 3 losing streams cancelled in **`<= 2.72 ms`** (at `32–33` tokens), saving **`1,439` decode tokens (`93.7%`)** with winner `512/512` uninterrupted.
- **True mid-stream `FI-08` (`SIGKILL vLLM-0` with `8` streams running, `10–11` tokens streamed)**: `8/8` disrupted streams recovered via logical-step failover to `vLLM-1`, `8/8` post-kill wave `0` errors.
- **Live `<tool_call>` pre-wake**: Real Qwen2.5-Coder output triggered `POST /sicp/tool-imminent`; cloud `HibernateLoop` pre-wake restored real `gVisor` in `158.8 ms`.
- **Honest boundary**: External L1/L2 KV offloading (`LMCache`) is explicitly **Out of Scope** (`LMCache 0.4.x` vs `vLLM 0.35.0` ABI incompatibility).
