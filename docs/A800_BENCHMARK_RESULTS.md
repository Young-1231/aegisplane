# NVIDIA A800 80GB Real Coding-Agent Inference Evaluation

> **Hardware**: 1× NVIDIA A800 80GB PCIe (dual `vLLM 0.35.0` instances on `:8000` & `:8001`, `--dtype bfloat16 --enable-prefix-caching --kv-cache-memory-bytes 14G` each, `Qwen2.5-Coder-7B-Instruct`).
> **Workload**: Real multi-file Go/Python/SQL repository Coding-Agent trajectories tokenized by `Qwen2.5-Coder-7B-Instruct` (`3,800` shared repo context tokens + `420` candidate branch tokens = `4,220` input tokens; `max_tokens = 256` for throughput/admission ablations, `max_tokens = 512` for `Promote` cancellation and mid-stream `FI-08`).
> **Cold-APC Fairness**: Every benchmark mode (`B0`, `B1`, `B2`, `B3`) prepends a unique per-mode/per-group nonce prefix so `vLLM` Automatic Prefix Caching (APC) starts **100% cold** for every mode — zero cross-mode cache leakage.
> **Raw Artifacts**: [`artifacts/eval/`](../artifacts/eval/) with [`SHA256SUMS.txt`](../artifacts/eval/SHA256SUMS.txt). Reproduce via [`scripts/eval/run_real_coding_eval.py`](../scripts/eval/run_real_coding_eval.py).

---

## 1. Constrained Logical KV Budget Ablation (Eval 1A: `8×8 = 64`, `max_tokens = 256`, Budget `8,192` Blocks)

Under a constrained logical KV admission budget (`8,192` 16-token blocks = `131,072` tokens) serving `8` concurrent Best-of-8 coding fork groups (`64` concurrent branches, each `4,220` input tokens):
- Flat accounting (`-tree-aware=false`) counts `64 × 4,220 = 270,080` logical tokens (`~16,880` blocks) — exceeding the `8,192`-block budget and triggering false `429` admission throttling.
- PrefixTrie accounting (`-tree-aware=true`) deduplicates the `3,800`-token shared prefix per fork group (`8 × (3,800 + 8×420) = 57,280` tokens ≈ `3,580` blocks), admitting all `64` branches cleanly.

| Mode | Completed | Wall Time (s) | Decode Throughput (tok/s) | False `429` Retries | Prime TTFT P50 (ms) | E2E P95 (ms) | vLLM Prefix Hit (%) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **B0** Direct `vLLM-0` (no router) | `64/64` | `11.66` | `1,269.5` | `0` | `1,889.2` | `6,388.1` | `78.54%` |
| **B2** `aegis` Flat (`-tree-aware=false`) | `64/64` | `11.81` | `1,293.3` | **`134`** | `1,903.1` | `6,519.0` | `78.54%` |
| **B3** `aegis` Tree-Aware (`-tree-aware=true`) | `64/64` | `11.76` | `1,279.9` | **`0`** | `1,910.1` | `6,467.8` | `78.54%` |

**Honest physical takeaway**: Under cold-APC fair evaluation with `max_tokens = 256` on a single GPU backend, steady-state completion time (`~11.7 s`) and prefix cache hit rate (`78.54%`) are bounded by physical GPU decode bandwidth and vLLM's own APC engine — an external router does **not** accelerate physical GPU matmuls. The concrete win of PrefixTrie tree-aware accounting is **eliminating `134 -> 0` false admission `429` rejections** (and the associated client backoff/retry storms) when flat per-branch accounting over-counts shared Coding-Agent prefixes against a tight KV quota.

---

## 2. Dual-Backend Affinity Comparison incl. Upstream Python `ThunderAgent` (Eval 1B: `4×8 = 32`, `max_tokens = 256`)

Two independent `vLLM 0.35.0` backends (`:8000` and `:8001`, `14 GiB` KV each) serving `4` Best-of-8 Coding-Agent groups (`32` streams), all cold-APC salted per mode:

| Mode | Completed | Wall Time (s) | Req/s | Decode Throughput (tok/s) | Fanout TTFT P95 (ms) | E2E P95 (ms) | vLLM Prefix Hit (%) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **B0** Dual Round-Robin (no affinity) | `32/32` | `15.51` | `2.06` | `527.9` | `1,009.8` | `7,991.1` | `78.50%` |
| **B1** Unmodified Upstream Python `ThunderAgent` (`--router tr`) | `32/32` | `8.71` | `3.67` | `947.9` | `1,006.0` | `4,676.5` | `77.98%` |
| **B2** `aegis` Go Flat (`-tree-aware=false`) | `32/32` | `8.61` | `3.71` | `951.0` | `931.1` | `4,604.9` | `78.50%` |
| **B3** `aegis` Go Tree-Aware (`-tree-aware=true`) | `32/32` | **`8.61`** | **`3.72`** | `926.0` | **`930.3`** | **`4,596.8`** | **`78.50%`** |

**Key findings**:
- Lineage-aware backend pinning (`B1/B2/B3`) is **`1.80×` faster** wall-clock (`8.61 s` vs `15.51 s`) and **`1.74×` lower E2E P95** (`4,596.8 ms` vs `7,991.1 ms`) than naive Dual Round-Robin (`B0`), because sibling branches stay pinned to the backend holding their shared `3,800`-token repository prefix.
- `aegis` Go router matches and slightly edges unmodified upstream Python `ThunderAgent` (`8.61 s` vs `8.71 s`; Fanout TTFT P95 `930.3 ms` vs `1,006.0 ms`, `-7.5%`) while adding control-plane `Promote` stream cancellation, `FI-08` circuit breaking, and `<tool_call>` sandbox pre-wake in a single static Go binary.

---

## 3. Best-of-4 `Promote` Real-Time In-Flight SSE Cancellation (`C6b`, `max_tokens = 512`)

Four concurrent sibling Coding-Agent branches decoding up to `512` tokens each; branch 0 is promoted once all 4 branches are actively streaming (`>= 24` tokens generated):

- **Winner branch**: Completed **`512/512` tokens** completely uninterrupted (`winner_uninterrupted: true`).
- **Losing branches (`3/3`)**: Cancelled via `POST /sicp/cancel-group` at **`[32, 32, 33]` tokens**.
- **End-to-end abort latency**: **`[2.72, 2.64, 2.55] ms`** (max **`2.72 ms`**).
- **Saved GPU decode tokens**: **`1,439` tokens (`93.7%` of losing-branch decode compute saved)**.

---

## 4. True Mid-Stream Physical Backend Crash Failover (`C6a` / `FI-08`, `max_tokens = 512`)

Eight concurrent Coding-Agent branches actively decoding on `vLLM-0`; physical `os.killpg(vLLM-0, SIGKILL)` is fired **mid-stream** after `vLLM-0 /metrics` confirms `vllm:num_requests_running == 8` and all 8 SSE streams have delivered `>= 8` real tokens:

- **Active streams on `vLLM-0` at `SIGKILL`**: **`8/8`** (`tokens_before_kill_per_stream = [11, 10, 10, 10, 10, 10, 10, 10]`).
- **Mid-stream disrupted streams**: **`8/8`** physically severed.
- **Logical-step recovery onto `vLLM-1`**: **`8/8` (`100%`)**.
- **Immediate post-kill concurrent wave (`8` fresh requests)**: **`8/8` succeeded, `0` errors**, wall time `3.029 s`, TTFT P50 `1,927.5 ms` on surviving `vLLM-1`.

---

## 5. Live `vLLM 0.35.0 /metrics` Telemetry & Real `<tool_call>` Pre-Wake (`C7`)

- **Live `/metrics` scraping**: `GET /sicp/queue-telemetry` reported `telemetry_available: true`, tracking real `vLLM 0.35.0` Prometheus metrics (`peak_running: 40`, `peak_kv_cache_usage: 0.0408`, `peak_queue_wait_sec: 0.1097`, `raw_vllm_queue_count: 53.0`).
- **Live `<tool_call>` pre-wake**: Real `Qwen2.5-Coder-7B-Instruct` ChatML output emitting `<tool_call> ... run_pytest ... </tool_call>` triggered `router` → `POST /sicp/tool-imminent` (`tool_imminent_fired: true`) with exact `(tenant_id, actor_uid, routing_id, epoch)`. Paired with the Alibaba Cloud `HibernateLoop` test (`artifacts/chaos/c7_hibernate_loop_cloud.jsonl`), `/sicp/tool-imminent` wakes a suspended `COLD_REMOTE` gVisor sandbox in `158.8 ms`.

---

## 6. Explicit Out-of-Scope Note (`LMCache`)
External L1/L2 KV cache offloading via `LMCache` is **out of scope**: on this A800 environment, `LMCache 0.4.x` is ABI-incompatible with `vLLM 0.35.0` (`vllm.config.kv_transfer` / connector interface mismatch). All KV prefix reuse in these benchmarks comes exclusively from unmodified `vLLM 0.35.0` native Automatic Prefix Caching (`--enable-prefix-caching`) combined with `aegis` router affinity and `cache_salt` isolation.
